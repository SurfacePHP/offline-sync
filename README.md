# SurfacePHP Offline Sync

Persistent offline edits for small collections of JSON records. Pure PHP,
using SurfacePHP's app-private `Storage` and file locks. No SQLite or native
plugin registration required.

```sh
composer config repositories.offline-sync vcs https://github.com/SurfacePHP/offline-sync.git
composer require surfacephp/offline-sync:dev-main
```

```php
use Surface\Storage;
use Surface\OfflineSync\SyncStore;

$notes = new SyncStore(new Storage('my.app'), "account:$accountId/notes");
$notes->put('note-12', ['title' => 'Bread']);
$note = $notes->get('note-12');
$batch = $notes->batch(50);
// Send only $batch['cursor'] and $batch['mutations'] to your authenticated API.
// In the success callback:
$notes->apply($batch, $reply);
```

Use a different scope per account and collection. `delete($key)` queues a
tombstone. `pending()` counts unsent edits. Use PHP arrays containing JSON
scalars and nested arrays. Storage is not encrypted. The entire collection
is rewritten per edit, so keep large assets elsewhere.

## Server contract

* The initial cursor is `null`. Each ordered mutation has a stable random
  `id`, a `key`, and a full replacement `value` or `null` for deletion.
* Authenticate and authorize every request. Deduplicate mutation IDs per
  account and collection, including after a lost response. Commit the whole
  batch before returning its IDs in order. Avoid parallel exchanges for one
  scope. Return an error instead of acknowledging rejected edits.
* Respond with `{"ack":["id1"],"cursor":"v42","changes":[{"key":"note-12","value":{"title":"Bread"}}]}`.
  Include changes since the submitted cursor through the committed batch.
  Use `ack: []` for a pull without edits. The new cursor is a nonempty string.
  Server changes override accepted records; newer unsent local edits remain
  visible until accepted. Resolve conflicts on the server.
* On failure retain the queue. Request a new batch when connectivity returns
  or after backoff. A stale response throws and leaves storage unchanged.
  The app owns scheduling and transport. `sync($exchange)` is a blocking
  convenience for workers: the closure receives cursor and mutations and
  returns the decoded reply.

Run `php tests/sync.php /path/to/surface/autoload.php` to exercise the protocol
against real local storage with a simulated server.
