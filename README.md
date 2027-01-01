<p align="center">
  <a href="https://github.com/SurfacePHP/surface"><img src="docs/banner.svg" alt="SurfacePHP Offline Sync" width="100%"></a>
</p>

<p align="center"><strong>Persistent offline records and incremental synchronization for SurfacePHP</strong></p>

<p align="center"><a href="LICENSE">MIT</a> · <a href="https://opencollective.com/surfacephp">Sponsor SurfacePHP</a></p>

Persistent offline edits for small collections of JSON records. Pure PHP,
using SurfacePHP's app-private `Storage` and file locks. No SQLite or native
plugin registration required.

```sh
# Run inside your project with the private catalog configured.
surface plugin add offline-sync
```

```php
use Surface\Storage;
use Surface\OfflineSync\OfflineSync;

$notes = new OfflineSync(new Storage('my.app'), "account:$accountId/notes");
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
* On failure retain the queue. A stale response throws and leaves storage
  unchanged. `sync($exchange)` sends one batch. The closure receives cursor
  and mutations and returns the decoded reply.

## Retry on reconnect (1.0.0)

Use the SDK's PSR-18 client support in an application worker. Configure
timeouts, TLS verification and streaming in the client. `http()` accepts
HTTPS endpoints and literal loopback HTTP addresses for integration tests.
It sends only cursor and mutations, reads at most 4 MiB of JSON and expects
HTTP 200. Use a client that does not follow redirects. The optional bearer
provider runs for each request; do not store access tokens in the outbox.

```php
$client = new GuzzleHttp\Client([
    'timeout' => 8, 'connect_timeout' => 3, 'stream' => true,
    'allow_redirects' => false, 'http_errors' => false,
]);
$exchange = OfflineSync::http($client, $endpoint, fn() => $session->accessToken());
$connectionChanged = $notes->onConnectivity($exchange, limit: 50);
// Register this listener once with the worker's connectivity event source.
$connectionChanged(false); // no HTTP
$sent = $connectionChanged(true); // retry persisted IDs, or pull if empty
```

The application supplies the connection state, e.g. the `connected` field
from the optional Network plugin. The first `true` and each transition
from `false` to `true` trigger a sync. Duplicate online notifications are
ignored, even after failure. Catch transport, storage and decoding errors
in the worker. For a retry while still online, call `sync($exchange)` after
backoff. Dropping the listener stops future retries. Disconnecting during a
request stops the drain after that batch. The drain covers at most the
initial pending count, leaving concurrent edits queued for the next sync.

These helpers are synchronous. Keep network calls off the UI thread. In
embedded builds without HTTPS streams, inject a TLS-capable application
client or use the existing `batch()` / `apply()` API with an asynchronous
transport. No background service, polling timer or permissions are added.
`http()` uses `psr/http-client` and `guzzlehttp/psr7` from the SDK. If
loading this package outside the SDK, install those dependencies in the
worker. A corrupt outbox, including duplicate or missing mutation IDs,
stops synchronization before the transport runs. Preserve the file and
recover it from a known good copy; do not assign replacement IDs.

## Migration to 1.0.0

The same PHP code runs on Linux, Android, Windows, macOS and iOS. Preserve
the storage directory and scope so pending edits stay accessible after an
upgrade. Never regenerate a mutation ID after a timeout. Handle lock and
write failures and malformed acknowledgements before updating the UI.
`batch()` accepts limits from 1 to 500. Run the `transactions` example
across four launches to simulate a lost reply and verify one commit per ID.

Run `php tests/sync.php /path/to/surface/autoload.php` to exercise the protocol
against real local storage with a simulated server. Run
`php tests/http.php /path/to/surface/autoload.php` with the PHP CLI to test
a temporary loopback HTTP service. It checks authentication, a missing
acknowledgement, a truncated reply, retry with the original IDs and a pull.
