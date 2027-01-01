<?php

declare(strict_types=1);

namespace Surface\OfflineSync;

use Closure;
use GuzzleHttp\Psr7\Request;
use GuzzleHttp\Psr7\Uri;
use InvalidArgumentException;
use Psr\Http\Client\ClientInterface;
use RuntimeException;
use Surface\Storage;
use UnexpectedValueException;

/** A complete-record outbox with optional application HTTP and connectivity adapters. */
final class OfflineSync
{
    private const MAX_REPLY = 4 * 1024 * 1024;
    private readonly string $file;

    public function __construct(private readonly Storage $storage, string $scope)
    {
        if ($scope === '') {
            throw new InvalidArgumentException('Provide an account and collection scope.');
        }
        $this->file = 'sync-' . hash('sha256', $scope) . '.json';
    }

    public function put(string $key, array $record): string
    {
        return $this->append($key, $record);
    }

    public function delete(string $key): string
    {
        return $this->append($key, null);
    }

    public function get(string $key): ?array
    {
        return $this->locked(function (array $state) use ($key) {
            // A tombstone takes priority over the committed record. Avoid
            // copying a large outbox merely to look up the most recent edit.
            for ($i = count($state['outbox']) - 1; $i >= 0; --$i) {
                if ($state['outbox'][$i]['key'] === $key) {
                    return $state['outbox'][$i]['value'];
                }
            }
            return $state['records'][$key] ?? null;
        });
    }

    public function pending(): int
    {
        return $this->locked(fn(array $state) => count($state['outbox']));
    }

    /** Send the returned cursor and mutations to the server. Retain the batch for apply(). */
    public function batch(int $limit = 50): array
    {
        self::checkLimit($limit);
        return $this->locked(fn(array $state) => [
            'store' => $this->file,
            'revision' => $state['revision'],
            'cursor' => $state['cursor'],
            'mutations' => array_slice($state['outbox'], 0, $limit),
        ]);
    }

    /** Acknowledge the whole batch atomically. Reject partial, stale and cross-account replies. */
    public function apply(array $batch, array $reply): void
    {
        $this->locked(function (array &$state) use ($batch, $reply) {
            $sent = $batch['mutations'] ?? null;
            if (($batch['store'] ?? null) !== $this->file || ($batch['revision'] ?? null) !== $state['revision']
                || !array_key_exists('cursor', $batch) || $batch['cursor'] !== $state['cursor']
                || !is_array($sent) || $sent !== array_slice($state['outbox'], 0, count($sent))) {
                throw new RuntimeException('Stale or mismatched sync batch.');
            }
            if (($reply['ack'] ?? null) !== array_column($sent, 'id')
                || !is_string($reply['cursor'] ?? null) || $reply['cursor'] === ''
                || !is_array($reply['changes'] ?? null) || !array_is_list($reply['changes'])) {
                throw new UnexpectedValueException('Incomplete sync reply.');
            }
            // Commit accepted writes first, then apply authoritative server changes in order.
            foreach ([$sent, $reply['changes']] as $changes) {
                foreach ($changes as $change) {
                    if (!self::validChange($change)) {
                        throw new UnexpectedValueException('Malformed record change.');
                    }
                    if ($change['value'] === null) {
                        unset($state['records'][$change['key']]);
                    } else {
                        $state['records'][$change['key']] = $change['value'];
                    }
                }
            }
            $state['outbox'] = array_slice($state['outbox'], count($sent));
            $state['cursor'] = $reply['cursor'];
            $state['revision']++;
        }, true);
    }

    /** A synchronous convenience for workers and command-line applications. */
    public function sync(Closure $exchange, int $limit = 50): int
    {
        $batch = $this->batch($limit);
        $reply = $exchange($batch['cursor'], $batch['mutations']);
        $this->apply($batch, $reply);
        return count($batch['mutations']);
    }

    /**
     * Build a sync() exchange using the application's PSR-18 client and its
     * timeout / TLS policy. Read the bearer token anew for every request.
     *
     * @param null|Closure(): string $bearer
     * @return Closure(?string, array): array
     */
    public static function http(ClientInterface $client, string $endpoint, ?Closure $bearer = null): Closure
    {
        $uri = new Uri($endpoint);
        $local = $uri->getScheme() === 'http' && in_array($uri->getHost(), ['127.0.0.1', '[::1]'], true);
        if ((!$local && $uri->getScheme() !== 'https') || $uri->getHost() === '' || $uri->getPort() === 0
            || $uri->getUserInfo() !== ''
            || $uri->getFragment() !== '' || preg_match('/[\x00-\x20\x7f\\\\]/', $endpoint)) {
            throw new InvalidArgumentException('Use an HTTPS sync endpoint or a loopback test server.');
        }
        return static function (?string $cursor, array $mutations) use ($client, $uri, $bearer): array {
            $headers = ['Content-Type' => 'application/json', 'Accept' => 'application/json'];
            if ($bearer !== null) {
                $token = $bearer();
                if (!is_string($token) || !preg_match('~^[a-zA-Z0-9._+/\x7e-]+=*$~D', $token)) {
                    throw new RuntimeException('Invalid sync credentials.');
                }
                $headers['Authorization'] = 'Bearer ' . $token;
            }
            $payload = json_encode(compact('cursor', 'mutations'), JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION);
            $response = $client->sendRequest(new Request('POST', $uri, $headers, $payload));
            $stream = $response->getBody();
            try {
                if ($response->getStatusCode() !== 200) {
                    throw new RuntimeException('Sync failed: HTTP ' . $response->getStatusCode());
                }
                $length = $response->getHeaderLine('Content-Length');
                if ($length !== '' && (!ctype_digit($length) || (int) $length > self::MAX_REPLY)) {
                    throw new UnexpectedValueException('Invalid sync response length.');
                }
                $size = $stream->isSeekable() ? $stream->getSize() : null;
                if ($size !== null && ($size > self::MAX_REPLY || ($length !== '' && $size !== (int) $length))) {
                    throw new UnexpectedValueException('Invalid sync response length.');
                }
                $limit = $length === '' ? self::MAX_REPLY + 1 : (int) $length;
                $body = '';
                while (strlen($body) < $limit) {
                    $part = $stream->read(min(65536, $limit - strlen($body)));
                    if ($part === '') {
                        if ($length !== '' || !$stream->eof()) {
                            throw new UnexpectedValueException('Incomplete sync response.');
                        }
                        break;
                    }
                    $body .= $part;
                }
                if (strlen($body) > self::MAX_REPLY) {
                    throw new UnexpectedValueException('Sync response exceeds 4 MiB.');
                }
                $shape = json_decode($body, flags: JSON_THROW_ON_ERROR);
                if (!is_array($shape->ack ?? null) || !is_array($shape->changes ?? null)) {
                    throw new UnexpectedValueException('Expected sync acknowledgement and change lists.');
                }
                unset($shape);
                return json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            } finally {
                $stream->close();
            }
        };
    }

    /**
     * Call the returned listener with connection state changes in a worker.
     * On each offline → online transition retry the existing outbox, or pull
     * once if empty. Do not chase new edits made while a batch is in flight.
     *
     * @return Closure(bool): int Number of acknowledged mutations.
     */
    public function onConnectivity(Closure $exchange, int $limit = 50): Closure
    {
        self::checkLimit($limit);
        $online = $running = false;
        return function (bool $connected) use ($exchange, $limit, &$online, &$running): int {
            if (!$connected) {
                $online = false;
                return 0;
            }
            if ($online || $running) {
                return 0;
            }
            $online = $running = true;
            try {
                $remaining = $this->pending();
                $total = 0;
                do {
                    $sent = $this->sync($exchange, min($limit, max(1, $remaining)));
                    $total += $sent;
                    $remaining -= $sent;
                } while ($online && $sent > 0 && $remaining > 0);
                return $total;
            } finally {
                $running = false;
            }
        };
    }

    private static function checkLimit(int $limit): void
    {
        if ($limit < 1 || $limit > 500) {
            throw new InvalidArgumentException('Batch size must be 1–500.');
        }
    }

    private static function validChange(mixed $change): bool
    {
        return is_array($change) && is_string($change['key'] ?? null) && $change['key'] !== ''
            && array_key_exists('value', $change) && ($change['value'] === null || is_array($change['value']));
    }

    private static function validateState(mixed $state): void
    {
        if (!is_int($state['revision'] ?? null) || $state['revision'] < 0 || !array_key_exists('cursor', $state)
            || ($state['cursor'] !== null && (!is_string($state['cursor']) || $state['cursor'] === ''))
            || !is_array($state['records'] ?? null) || !is_array($state['outbox'] ?? null)
            || !array_is_list($state['outbox'])) {
            throw new UnexpectedValueException('Corrupt sync store.');
        }
        foreach ($state['records'] as $key => $record) {
            if ($key === '' || !is_array($record)) {
                throw new UnexpectedValueException('Corrupt sync record.');
            }
        }
        $ids = [];
        foreach ($state['outbox'] as $change) {
            if (!self::validChange($change) || !is_string($change['id'] ?? null)
                || !preg_match('/^[a-f0-9]{32}$/D', $change['id']) || isset($ids[$change['id']])) {
                throw new UnexpectedValueException('Corrupt sync outbox.');
            }
            $ids[$change['id']] = true;
        }
    }

    private function append(string $key, ?array $value): string
    {
        if ($key === '') {
            throw new InvalidArgumentException('Record key must not be empty.');
        }
        return $this->locked(function (array &$state) use ($key, $value) {
            $id = bin2hex(random_bytes(16));
            $state['outbox'][] = compact('id', 'key', 'value');
            return $id;
        }, true);
    }

    private function locked(Closure $operation, bool $write = false): mixed
    {
        $lock = fopen($this->storage->directory() . '/' . $this->file . '.lock', 'c+');
        if (!$lock) {
            throw new RuntimeException('Cannot open sync lock.');
        }
        try {
            if (!flock($lock, $write ? LOCK_EX : LOCK_SH)) {
                throw new RuntimeException('Cannot lock sync store.');
            }
            $state = $this->storage->exists($this->file)
                ? json_decode($this->storage->read($this->file), true, flags: JSON_THROW_ON_ERROR)
                : ['revision' => 0, 'cursor' => null, 'records' => [], 'outbox' => []];
            self::validateState($state);
            $result = $operation($state);
            if ($write) {
                $this->storage->write($this->file, json_encode($state, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION));
            }
            return $result;
        } finally {
            fclose($lock);
        }
    }
}
