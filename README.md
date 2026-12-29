# redis-broker

Self-contained Redis Streams message broker for PHP 8.5 (composer package, phpredis ext-redis).
Producer + consumer, atomic Lua scripts, back-pressure, SysV bulkhead, wake-on-arrival (no
polling), retries, optional dead-letter queue, optional transactional outbox.

## Layout

```
packages/redis-broker/
├─ composer.json, phpstan.neon          # PSR-4 RedisBroker\ → src/; php ^8.5, ext-redis >= 6.3
├─ example.php                          # runnable usage cases (argv-selected, self-cleaning)
├─ tests.php                            # e2e suite — sections publish..garbage (42 checks), self-contained
├─ .env                                 # local copy of the repo .env (outbox example creds)
├─ config/
│  ├─ redis/docker/redis.conf           # durable config, mounted read-only by docker-compose redis-n
│  ├─ redis/native/redis.conf           # bare-metal variant (same persistence, host paths)
│  └─ db/outbox.sql                     # outbox DDL
└─ src/                                 # Broker, Config, Connection(+ConnectionLost),
                                        # Envelope, Producer, Consumer, Bulkhead,
                                        # Outbox/{OutboxStore, DbOutbox, OutBoxWorker}, exceptions
```

## Quick start

```php
$broker = new RedisBroker\Broker([
    'host' => '127.0.0.1',          // port 6379, db 0 by default
    'maxLen' => 10_000,             // per-route XLEN cap -> back-pressure
    'retries' => 3,                 // total attempts per message (first included)
    'dlq' => false,                 // true -> br:dlq:{route} on exhaustion
    'bulkheadMaxPublishers' => null,// int -> SysV semaphore caps concurrent producers
]);

// Producing in a loop: build the $body payload per iteration, publish one by one.
// $body is a plain string (wrap structured data in json_encode yourself).
// When the route is at its maxLen cap, publish() blocks (back-pressure) until
// capacity frees up — nothing is lost, nothing is trimmed.
$producer = $broker->producer(['publishTimeoutMs' => 30_000]);
for ($i = 1; $i <= 100; $i++) {
    $body = json_encode(['orderId' => $i, 'status' => 'new']);
    $producer->publish('orders.imported', $body);
}

$consumer = $broker->consumer([
    'handlers' => [
        'orders.imported' => function (string $body, array $envelope): void {
            // $envelope: uuid, route, body, attempt, producer, publishedAtMs
        },
    ],
    'blockMs' => 5_000,       // XREADGROUP BLOCK — the wake mechanism
    'leaseMs' => 300_000,     // MUST exceed worst-case handler runtime
]);
$consumer->run();             // loops forever, survives Redis restarts
```

`$broker->depth('route.name')` → `['waiting' => n, 'inFlight' => n, 'dlq' => n]`.

## How it works

- **Queues**: one stream per route, `br:q:{route}` — the stream name IS the routing key.
  Group `workers`, consumer names default to `host:pid`.
- **Atomicity**: three Lua scripts (publish with cap check / ack = XACK+XDEL / fail =
  XACK+XDEL + retry-or-DLQ), each via EVALSHA. Every ack pairs XDEL because XLEN never
  shrinks from XACK alone, and the back-pressure cap counts XLEN.
- **Back-pressure**: publish returns FULL at XLEN >= maxLen; the producer then backs off
  with exponential + jittered sleeps up to `publishTimeoutMs` and throws
  `RedisBroker\QueueFullException`. Redis OOM errors (maxmemory + noeviction) are treated
  the same way. Producers never overwrite or trim — they stop.
- **Bulkhead**: `bulkheadMaxPublishers => n` caps concurrent publishers per host/container
  via a SysV semaphore (sem_get/sem_acquire around each Redis call). SEM_UNDO releases
  slots from killed processes. Requires `ext-sysvsem`; null disables it. The semaphore
  wait shares the producer's `publishTimeoutMs` deadline — a wedged publisher cannot
  block every other producer on the host forever (it throws QueueException instead).
- **Wake**: consumers idle inside `XREADGROUP ... BLOCK` — Redis wakes them on arrival.
  No pub/sub, no polling, idle cost is one blocked read.
- **Resilience**: `Consumer::run()` survives Redis restarts — consumer groups are
  re-created when a stream reappears (`NOGROUP`) — and paces outages with a minimal
  circuit breaker: each consecutive failure (connection loss AND recoverable
  server-state errors surfacing as QueueException, e.g. `-LOADING` after restart,
  `-READONLY` during failover, `WRONGTYPE` on a clobbered key) doubles the retry
  pause (1s, 2s, 4s ... capped at 30s); any successful iteration resets it. Every
  breaker step is logged as "recoverable iteration error". The PEL keeps every
  re-startable message safe, so retrying the iteration from zero is always sound.
- **Locks / crash recovery**: an unread entry in the group's pending list (PEL) is the
  per-message lock. `XAUTOCLAIM` re-claims entries idle > `leaseMs` every
  `reclaimEveryMs`, so a crashed consumer's work is redelivered; attempt counts are NOT
  incremented on claim — only handler failures bump them. One claim pass touches at most
  `batchSize` entries (cursor restarts each pass) — large crash backlogs drain at
  `batchSize` per `reclaimEveryMs` tick.
- **Retries / DLQ**: on handler throw, the fail script atomically re-enqueues the message
  at the tail with attempt+1 (same uuid); at max attempts it goes to `br:dlq:{route}` with
  `lastError` + `failedAt`, or is dropped (+ error_log) when DLQ is off. Retry at a full
  stream degrades to DLQ (or drop) — and every DROP (with or without attempts left,
  DLQ on or off) is logged with route, entry id, attempt count and uuid, so a silent
  loss is impossible. DLQ is never auto-trimmed: `XTRIM MAXLEN br:dlq:{route} N`.

## Architecture: files ↔ Redis keys ↔ flow

```
 ┌───────────────────────┐  publish(route, body)
 │ Producer.php          │ ─── ① PUBLISH_LUA ──►  br:q:{route}              │
 │ (Envelope, Bulkhead)  │        XLEN ≥ maxLen ⇒ FULL → backoff  (stream    │
 └───────────────────────┘                                       per route   │
 ┌───────────────────────┐                                        group      │ re-ADD
 │ DatabaselOutbox       │  runOnce(): poll pending db rows →                │ (attempt+1 on failure)
 │ + OutboxWorker.php    │  publish to Redis → rows markPublished "workers") │
 └───────────────────────┘                                                   │
                                                                             ▼
 ┌───────────────────────┐  XREADGROUP GROUP workers <name> COUNT n BLOCK ms
 │ Consumer.php          │ ────── wakes on arrival (no polling) ──────────┘
 │ (Envelope, dedupe)    │            │
 └───────────────────────┘            ▼
                            handler(route)(body, envelope)
                                      │
        dedupe (dedupeTtlSec > 0):    ├─ duplicate of started attempt ─► ② ACK_LUA (skip)
        br:seen:{uuid} = highest      ├─ handler ok ─────────────────► ② ACK_LUA: XACK + XDEL
        started attempt, atomic       └─ handler throw ──────────────►  ③ FAIL_LUA:
                                        (④ DEDUPE_LUA reserves)          attempt+1 < retries → re-ADD br:q:{route}
                                                                         exhausted → XADD br:dlq:{route} | DROP

 reclaim (crash recovery):  Consumer.php ── XAUTOCLAIM br:q:{route} idle > leaseMs ──► handler re-runs
 depth (Broker.php):        XLEN br:q + XPENDING workers + XLEN br:dlq: → {waiting, inFlight, dlq}
 bulkhead (Bulkhead.php):   SysV sem_get/sem_acquire — process level, no Redis key
```

Keys: `br:q:{route}` queue, routing = stream name · `br:dlq:{route}` dead letters
(envelope + lastError + failedAt) · `br:seen:{uuid}` exactly-once reservation ·
group `workers` fixed · envelope travels in stream field `p` (JSON).

## Delivery semantics

**At-least-once by default.** Duplicates are possible when a consumer dies after the handler but
before ACK, or when a handler runs longer than `leaseMs` (then two workers can hold the
same message). Handlers must be idempotent or dedupe by `$envelope['uuid']`.

### Exactly-once processing (`dedupeTtlSec`)

Set `'dedupeTtlSec' => N` (N > 0 seconds) for a "handled successfully only once"
guarantee: before the handler runs, one atomic Lua script reserves `(uuid, attempt)` in
`br:seen:{uuid}` (marker = highest attempt started, TTLed). Duplicate deliveries of an
already-started attempt get ACKed and skipped — outbox re-publishes, crashed-before-ACK
redeliveries, and concurrent claims all collapse to one handler execution. A *failed*
attempt never blocks its retry (a strictly newer attempt always wins the marker).

Three honest limits:
- If the handler is killed silently mid-run, its reservation makes the outcome unknown —
  that delivery is **not** redone (once wins over redo). Keep the side effect
  transactional with your data if unknown outcomes must redrive.
- The TTL must outlive the slowest redelivery you expect — at least `leaseMs` + the
  full retry chain.
- With dedupe on, re-publishing a DLQ'd `toDlq()` envelope (same uuid + attempt) while
  the marker lives (within TTL) is skipped, not reprocessed — DLQ replay must mint a
  fresh uuid (or wait out the TTL). A corrupt (non-numeric) `br:seen:{uuid}` marker is
  treated as absent and overwritten, never a script error.

Without the option, the at-least-once behavior above applies unchanged.

## Durability (power-off)

`config/redis/docker/redis.conf` (mounted by docker-compose redis-n): AOF on, `appendfsync everysec`
(≤1 s of writes can be lost on hard power-off; switch to `always` for zero loss at a
latency cost), RDB preamble + scheduled snapshots, `maxmemory-policy noeviction`. No
`maxmemory` is set — capacity protection lives in the XLEN caps + bulkhead; add
`maxmemory <size>` to also get OOM-driven back-pressure from Redis itself.

**Bare-metal / non-docker install:** use `config/redis/native/redis.conf` — same persistence block,
but self-daemonizing with host-standard paths (`/var/lib/redis`, logfile, pidfile):

```
install -d -o redis -g redis /var/lib/redis /var/log/redis /var/run/redis
cp packages/redis-broker/config/redis/native/redis.conf /etc/redis/redis.conf
redis-server /etc/redis/redis.conf
```

Under systemd, launch the unit with `--daemonize no --supervised systemd` and
`Type=notify` (comment in the config covers both styles). Bind stays `127.0.0.1`: the
package assumes same-host clients and `Connection` has no AUTH support — do not expose
the port remotely.

## Transactional outbox (optional)

For producers whose DB write and Redis publish must not diverge: insert an outbox row in
the same DB transaction, run the relay as a worker. Schema is in `config/db/outbox.sql` (not
auto-created).

```php
$store = new RedisBroker\Outbox\DbOutbox($pdo);            // PDO with the app's transaction scope
// inside your DB transaction: $store->enqueue('route.name', $body);

$relay = new RedisBroker\Outbox\OutBoxWorker($broker, $store);
$relay->run();                 // poll -> publish -> mark; at-least-once
```

If the relay crashes between publish and mark, the row is re-published next poll — dedupe
by envelope `uuid` on the consumer side. `claimUnpublished()` selects pending rows under
`FOR UPDATE SKIP LOCKED` inside a short transaction, so two relays never hand out the
same row (MySQL 8+).

## Install / adoption here

The package lives in `packages/redis-broker/` and is composer-autoloadable on its own
(`composer.json`, PSR-4 `RedisBroker\ => src/`). This repo's root `composer.json` pins
`platform.php: 7.4`, so the app adopts it later by adding a path repository:

```json
"repositories": [{ "type": "path", "url": "packages/redis-broker" }],
"require": { "components/redis-broker": "@dev" }
```

Until then, note the package is self-contained: `example.php` and `tests.php` bootstrap
from its own `vendor/autoload.php`; the root `tests/redis_broker_test.php` is a forwarder
to the package suite.

## Tests & examples

```
php -d display_errors=1 -d error_reporting=E_ALL tests.php [all|publish|consume|retry|dlqoff|reclaim|depth|dedupe|bulkhead|outbox|resilience|failureloss|utf8|virgin|garbage]
```

Standalone on the host (phpredis >= 6.3, ext-sysvsem, Redis >= 6.2 for XAUTOCLAIM) or
`docker compose exec app-n ... packages/redis-broker/tests.php ...` in the app repo. No
composer install needed — tests.php falls back to its own PSR-4 `src/` autoloader.

`tests/redis_broker_test.php` at the repo root forwards to the package suite.

## Known limits

- Drivers: phpredis only (`ext-redis >= 6.3`); PHP 8.5 only.
- SysV bulkhead is per host/container (IPC namespace), Linux only.
- One consumer group (`workers`) per stream by design.
- Bodies are strings (wrap them in JSON yourself as needed); envelopes are JSON.
