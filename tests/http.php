<?php

declare(strict_types=1);

use GuzzleHttp\Client;
use GuzzleHttp\Handler\StreamHandler;
use Surface\OfflineSync\OfflineSync;
use Surface\Storage;

// Disposable loopback service. A commit and its acknowledgement can fail independently.
if (PHP_SAPI === 'cli-server') {
    $file = getenv('TEST_SYNC_LEDGER');
    if (!$file || $_SERVER['REMOTE_ADDR'] !== '127.0.0.1' || $_SERVER['REQUEST_METHOD'] !== 'POST'
        || $_SERVER['REQUEST_URI'] !== '/sync' || ($_SERVER['CONTENT_TYPE'] ?? '') !== 'application/json'
        || ($_SERVER['CONTENT_LENGTH'] ?? 0) > 8192) {
        http_response_code(400);
        return;
    }
    $data = is_file($file) ? json_decode(file_get_contents($file), true, flags: JSON_THROW_ON_ERROR)
                           : ['accepted' => [], 'requests' => []];
    $attempt = count($data['requests']) + 1;
    if (($_SERVER['HTTP_AUTHORIZATION'] ?? '') !== "Bearer fixture-$attempt") {
        http_response_code(401);
        return;
    }
    $body = json_decode(file_get_contents('php://input'), true, flags: JSON_THROW_ON_ERROR);
    if (array_keys($body) !== ['cursor', 'mutations'] || count($body['mutations']) > 1) {
        http_response_code(422);
        return;
    }
    $ids = [];
    foreach ($body['mutations'] as $edit) {
        $id = $edit['id'];
        if (isset($data['accepted'][$id]) && $edit !== $data['accepted'][$id]) {
            http_response_code(409);
            return;
        }
        $data['accepted'][$id] = $edit;
        $ids[] = $id;
    }
    $data['requests'][] = [$body['cursor'], $ids];
    file_put_contents($file, json_encode($data, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION), LOCK_EX);
    if ($attempt === 1) {
        http_response_code(204);
        return;
    }
    $response = json_encode(['ack' => $ids, 'cursor' => 'c' . count($data['accepted']),
        'changes' => $ids ? [] : [['key' => 'remote', 'value' => ['title' => 'Привет Ω']]]], JSON_THROW_ON_ERROR);
    header('Content-Type: application/json');
    header('Content-Length: ' . (strlen($response) + ($attempt === 2 ? 3 : 0)));
    echo $response;
    return;
}

require ($argv[1] ?? dirname(__DIR__) . '/vendor/autoload.php');
require_once dirname(__DIR__) . '/src/OfflineSync.php';

function verify(bool $condition): void
{
    if (!$condition) throw new LogicException('Check failed at ' . debug_backtrace()[0]['line']);
}

$dir = sys_get_temp_dir() . '/surface-sync-http-' . bin2hex(random_bytes(8));
mkdir($dir, 0700);
putenv("SURFACE_DATA_DIR=$dir");
$ledger = "$dir/requests.json";
$socket = stream_socket_server('tcp://127.0.0.1:0');
$address = stream_socket_get_name($socket, false);
fclose($socket);
$process = proc_open([PHP_BINARY, '-n', '-S', $address, __FILE__],
    [STDIN, ['file', "$dir/server.log", 'a'], ['file', "$dir/server.log", 'a']], $pipes, $dir,
    ['TEST_SYNC_LEDGER' => $ledger, 'HOME' => $dir, 'PATH' => getenv('PATH')]);
try {
    $deadline = microtime(true) + 5;
    while (!$ready = @stream_socket_client("tcp://$address", timeout: 0.3)) {
        verify(microtime(true) < $deadline && proc_get_status($process)['running']);
        usleep(20_000);
    }
    fclose($ready);
    verify(proc_get_status($process)['running']);
    $client = new Client(['handler' => new StreamHandler(), 'timeout' => 3, 'stream' => true,
        'allow_redirects' => false, 'http_errors' => false, 'proxy' => '']);
    $endpoint = "http://$address/sync";
    $store = new OfflineSync(new Storage(), 'test/http');
    $first = $store->put('note', ['text' => 'Ω', 'number' => 1.0]);
    $second = $store->delete('note');
    $before = $store->batch();
    $attempt = 0;
    $exchange = OfflineSync::http($client, $endpoint, static function () use (&$attempt): string {
        return 'fixture-' . ++$attempt;
    });
    foreach (['Sync failed: HTTP 401', 'Sync failed: HTTP 204', 'Incomplete sync response.'] as $i => $expected) {
        $listener = $store->onConnectivity($i === 0 ? OfflineSync::http($client, $endpoint) : $exchange, 1);
        verify($listener(false) === 0);
        try {
            $listener(true);
            throw new LogicException('Expected a failed exchange');
        } catch (RuntimeException $error) {
            verify($error->getMessage() === $expected);
        }
        verify($listener(true) === 0);
        $store = new OfflineSync(new Storage(), 'test/http');
        verify($store->batch() === $before && $attempt === $i);
    }
    $listener = $store->onConnectivity($exchange, 1);
    verify($listener(true) === 2 && $store->pending() === 0 && $store->get('note') === null);
    verify($listener(false) === 0 && $listener(true) === 0 && $store->get('remote') === ['title' => 'Привет Ω']);
    $data = json_decode(file_get_contents($ledger), true, flags: JSON_THROW_ON_ERROR);
    verify(array_keys($data['accepted']) === [$first, $second] && $attempt === 5);
    verify($data['accepted'][$first]['value']['number'] === 1.0);
    verify($data['requests'] === [[null, [$first]], [null, [$first]], [null, [$first]], ['c1', [$second]], ['c2', []]]);
    echo "Loopback HTTP passed: 401, lost acknowledgement, truncated response, 5 authenticated requests, 2 unique edits, pull\n";
} finally {
    if (is_resource($process)) {
        proc_terminate($process);
        proc_close($process);
    }
    foreach (glob("$dir/*") as $file) unlink($file);
    rmdir($dir);
}
