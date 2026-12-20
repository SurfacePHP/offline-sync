<?php

declare(strict_types=1);

use Surface\OfflineSync\OfflineSync;
use Surface\Storage;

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
} finally {
    foreach (glob("$dir/*") as $file) unlink($file);
    if (is_dir($dir)) rmdir($dir);
}
