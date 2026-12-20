<?php

declare(strict_types=1);

namespace Surface\OfflineSync;

use Closure;
use InvalidArgumentException;
use RuntimeException;
use Surface\Storage;
use UnexpectedValueException;

/** A complete-record outbox. The application owns transport and scheduling. */
final class OfflineSync
{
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
            $pending = array_find(array_reverse($state['outbox']), fn($item) => $item['key'] === $key);
            return $pending !== null ? $pending['value'] : ($state['records'][$key] ?? null);
        });
    }

    public function pending(): int
    {
        return $this->locked(fn(array $state) => count($state['outbox']));
    }

    /** Send the returned cursor and mutations to the server. Retain the batch for apply(). */
    public function batch(int $limit = 50): array
    {
        if ($limit < 1 || $limit > 500) {
            throw new InvalidArgumentException('Batch size must be 1–500.');
        }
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
                    if (!is_array($change) || !is_string($change['key'] ?? null) || $change['key'] === ''
                        || !array_key_exists('value', $change)
                        || ($change['value'] !== null && !is_array($change['value']))) {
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
            if (!is_int($state['revision'] ?? null) || !array_key_exists('cursor', $state)
                || !is_array($state['records'] ?? null) || !is_array($state['outbox'] ?? null)
                || !array_is_list($state['outbox'])) {
                throw new UnexpectedValueException('Corrupt sync store.');
            }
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
