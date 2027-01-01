<?php

declare(strict_types=1);

use Surface\OfflineSync\OfflineSync;
use Surface\Storage;
use GuzzleHttp\Psr7\Response;
use Psr\Http\Client\ClientInterface;
use Psr\Http\Message\RequestInterface;
use Psr\Http\Message\ResponseInterface;

require ($argv[1] ?? dirname(__DIR__) . '/vendor/autoload.php');
require_once dirname(__DIR__) . '/src/OfflineSync.php';

function check(bool $condition): void
{
    if (!$condition) throw new LogicException('Check failed at ' . debug_backtrace()[0]['line']);
}

function reject(Closure $attempt): void
{
    try {
        $attempt();
    } catch (RuntimeException) {
        return;
    }
    throw new LogicException('Expected failure');
}

$dir = sys_get_temp_dir() . '/surface-sync-' . bin2hex(random_bytes(8));
putenv("SURFACE_DATA_DIR=$dir");
try {
    $a = new OfflineSync(new Storage(), 'user:1/notes');
    $id = $a->put('note', ['v' => 1]);
    reject(fn() => $a->sync(fn() => throw new RuntimeException('Offline')));
    $b = new OfflineSync(new Storage(), 'user:1/notes');
    $batch = $b->batch();
    check($batch['mutations'][0]['id'] === $id && $b->get('note') === ['v' => 1]);
    $other = new OfflineSync(new Storage(), 'user:2/notes');
    check($other->get('note') === null);
    $reply = ['ack' => [$id], 'cursor' => 'c1', 'changes' => [['key' => 'note', 'value' => ['v' => 2]]]];
    reject(fn() => $other->apply($batch, $reply));
    reject(fn() => $b->apply($batch, ['ack' => []] + $reply));
    reject(fn() => $b->apply($batch, ['changes' => [['key' => 'note']]] + $reply));
    check($a->batch() === $batch);
    $a->put('note', ['v' => 3]);
    $b->apply($batch, $reply);
    check($a->pending() === 1 && $a->get('note') === ['v' => 3]);
    reject(fn() => $a->apply($batch, $reply));
    $b->delete('note');
    check($a->get('note') === null);
    $echo = fn($cursor, $items) => ['ack' => array_column($items, 'id'), 'cursor' => $cursor . 'x', 'changes' => []];
    check($a->sync($echo, 1) === 1 && $a->pending() === 1);
    check($a->sync($echo) === 1 && $b->get('note') === null);
    $a->sync(fn() => ['cursor' => 'c4', 'ack' => [], 'changes' => [['key' => 'new', 'value' => ['n' => 7]]]]);
    check($b->get('new') === ['n' => 7] && $b->pending() === 0);
    echo "Offline sync persistence, retry, validation, isolation and reconciliation passed\n";

    $client = new class implements ClientInterface {
        public array $sent = [];
        public array $commits = [];
        public ?Response $next = null;

        public function sendRequest(RequestInterface $request): ResponseInterface
        {
            check($request->getMethod() === 'POST' && (string) $request->getUri() === 'https://example.invalid/sync');
            check($request->getHeaderLine('Content-Type') === 'application/json');
            check($request->getHeaderLine('Authorization') === 'Bearer synthetic-' . count($this->sent));
            $body = json_decode((string) $request->getBody(), true, flags: JSON_THROW_ON_ERROR);
            check(array_keys($body) === ['cursor', 'mutations']);
            $this->sent[] = $body;
            $ids = [];
            foreach ($body['mutations'] as $change) {
                $id = $change['id'];
                check(!isset($this->commits[$id]) || $this->commits[$id] === $change);
                $this->commits[$id] = $change;
                $ids[] = $id;
            }
            if ($this->next !== null) {
                $reply = $this->next;
                $this->next = null;
                return $reply;
            }
            return new Response(200, [], json_encode([
                'ack' => $ids, 'cursor' => 'http-' . count($this->commits), 'changes' => [],
            ], JSON_THROW_ON_ERROR));
        }
    };
    $url = 'https://example.invalid/sync';
    foreach (['http://example.invalid', 'http://127.0.0.1@example.invalid', 'http://127.0.0.1:0',
              'https://example.invalid:0', 'file:///tmp', '/sync', "$url#secret"] as $bad) {
        try {
            OfflineSync::http($client, $bad);
            throw new LogicException('Accepted invalid endpoint');
        } catch (InvalidArgumentException) {
        }
    }
    $exchange = OfflineSync::http($client, $url, fn() => 'synthetic-' . count($client->sent));
    $listen = $a->onConnectivity($exchange, 1);
    $one = $a->put('a', ['name' => 'Привет Ω', 'amount' => 1.0]);
    $two = $a->delete('new');
    check($listen(false) === 0 && !$client->sent);
    reject(fn() => $a->sync(OfflineSync::http($client, $url, fn() => "bad\r\nvalue")));
    check(!$client->sent && $a->pending() === 2);
    $client->next = new Response(204);
    reject(fn() => $listen(true));
    check($a->pending() === 2 && count($client->commits) === 1 && $listen(true) === 0);
    check($listen(false) === 0 && $listen(true) === 2 && $listen(true) === 0);
    check(count($client->sent) === 3 && $client->sent[0] === $client->sent[1]);
    check($client->sent[2]['cursor'] === 'http-1' && array_keys($client->commits) === [$one, $two]);
    check($a->pending() === 0 && $b->get('a')['amount'] === 1.0 && $b->get('new') === null);
    check($listen(false) === 0 && $listen(true) === 0 && count($client->sent) === 4);
    $valid = '{"ack":[],"changes":[],"cursor":"unexpected"}';
    foreach ([
        new Response(307, ['Location' => 'https://example.invalid/other']),
        new Response(401), new Response(503), new Response(200, ['Content-Length' => '90'], '{}'),
        new Response(200, ['Content-Length' => '4194305']), new Response(200, [], '[]'),
        new Response(200, ['Content-Length' => strlen($valid)], $valid . 'trailing'),
        new Response(200, [], '{"ack":{},"changes":[],"cursor":"bogus"}'),
    ] as $bad) {
        $client->next = $bad;
        $before = $a->batch();
        reject(fn() => $a->sync($exchange));
        check($before === $a->batch() && !$bad->getBody()->isReadable());
    }
    $a->put('b', ['n' => 1]);
    $a->put('b', ['n' => 2]);
    $interrupt = $a->onConnectivity(function ($cursor, $edits) use (&$interrupt, $a, $echo) {
        check($interrupt(true) === 0);
        $a->put('b', ['n' => 3]);
        $interrupt(false);
        return $echo($cursor, $edits);
    }, 1);
    check($interrupt(true) === 1 && $a->pending() === 2 && $a->get('b') === ['n' => 3]);
    $drain = $a->onConnectivity(function ($cursor, $edits) use ($a, $echo) {
        $a->put('during', ['ok' => true]);
        return $echo($cursor, $edits);
    }, 1);
    check($drain(true) === 2 && $a->pending() === 2);
    echo "PSR-18, authentication, reconnect, deduplication, bounded drain and interruption passed\n";
    $file = $dir . '/' . $a->batch()['store'];
    $saved = file_get_contents($file);
    $state = json_decode($saved, true, flags: JSON_THROW_ON_ERROR);
    $first = $state['outbox'][0];
    $count = count($client->sent);
    foreach ([
        ['revision' => -1], ['cursor' => false], ['records' => ['a' => null]],
        ['outbox' => [['key' => 'a', 'value' => null]]],
        ['outbox' => [['id' => 'bad'] + $first]], ['outbox' => [$first, $first]],
        ['outbox' => [['value' => 123] + $first]],
    ] as $corrupted) {
        $raw = json_encode($corrupted + $state, JSON_THROW_ON_ERROR);
        file_put_contents($file, $raw);
        reject(fn() => $a->sync($exchange));
        reject(fn() => $a->delete('a'));
        check(file_get_contents($file) === $raw && count($client->sent) === $count);
    }
    file_put_contents($file, $saved);
    check($b->pending() === 2 && $b->get('during') === ['ok' => true]);
    echo "Corrupt state and duplicate IDs preserved without sending or overwriting the queue\n";
} finally {
    foreach (glob("$dir/*") as $file) unlink($file);
    if (is_dir($dir)) rmdir($dir);
}
