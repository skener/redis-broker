<?php

declare(strict_types=1);

/**
 * Redis broker e2e suite (CLI, hand-rolled; hand-tally per run).
 * Run one section or all:  php tests.php [section]
 * Sections: publish consume retry dlqoff reclaim depth dedupe bulkhead outbox
 *           resilience failureloss utf8 virgin garbage | all
 * Self-contained: uses vendor/autoload.php, falls back to a src/ PSR-4 autoloader.
 */
if (is_file(__DIR__ . '/vendor/autoload.php')) {
    require_once __DIR__ . '/vendor/autoload.php';
} else {
    // Standalone-run fallback: map RedisBroker\ to src/ without a composer install.
    spl_autoload_register(static function (string $class): void {
        if (str_starts_with($class, 'RedisBroker\\')) {
            $path = __DIR__ . '/src/' . str_replace('\\', '/', substr($class, strlen('RedisBroker\\'))) . '.php';
            if (is_file($path)) {
                require_once $path;
            }
        }
    });
}

use RedisBroker\Broker;
use RedisBroker\Bulkhead;
use RedisBroker\Consumer;
use RedisBroker\Envelope;
use RedisBroker\Outbox\DbOutbox;
use RedisBroker\Outbox\OutBoxWorker;
use RedisBroker\QueueFullException;

$GLOBALS['failures'] = 0;
$GLOBALS['passes'] = 0;

function ok(bool $cond, string $name): void
{
    echo ($cond ? 'PASS ' : 'FAIL ') . $name . "\n";
    $cond ? $GLOBALS['passes']++ : $GLOBALS['failures']++;
}

function brokerWith(array $cfg = []): Broker
{
    return new Broker(array_merge(['host' => '127.0.0.1'], $cfg));
}

function drain(Consumer $consumer, int $maxIterations = 300): void
{
    for ($i = 0; $i < $maxIterations && $consumer->once(); $i++) {
    }
}

function pendingCount(\Redis $redis, string $key): int
{
    // phpredis xPending summary: [0] => pending count, [1] => min, [2] => max, [3] => consumers
    $summary = $redis->xPending($key, 'workers');

    return is_array($summary) && isset($summary[0]) && is_int($summary[0]) ? $summary[0] : -1;
}

function ensureGroupRaw(\Redis $redis, string $key): void
{
    try {
        if (!$redis->xgroup('CREATE', $key, 'workers', '0', true)) {
            $redis->clearLastError();
        }
    } catch (\RedisException $e) {
        if (!str_contains($e->getMessage(), 'BUSYGROUP')) {
            throw $e;
        }
    }
}

function cleanup(\Redis $redis, array $keys): void
{
    foreach ($keys as $key) {
        if ($key !== null) {
            $redis->del($key);
        }
    }
}

function section(string $name): void
{
    echo "\n=== {$name} ===\n";
}

function loadEnvFile(string $path): array
{
    $env = [];
    foreach (file($path, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: [] as $line) {
        $line = trim($line);
        if ($line === '' || str_starts_with($line, '#') || !str_contains($line, '=')) {
            continue;
        }
        [$k, $v] = explode('=', $line, 2);
        $env[trim($k)] = trim($v, "\"'");
    }

    return $env;
}

// ---------- sections ----------

function sectionPublish(\Redis $redis): void
{
    section('publish');
    $suffix = uniqid();
    $route = "t.pub.{$suffix}";
    $broker = brokerWith(['maxLen' => 3]);
    $producer = $broker->producer(['publishTimeoutMs' => 500, 'backoffBaseMs' => 20, 'backoffMaxMs' => 100]);
    $key = $broker->queueKey($route);

    $id1 = $producer->publish($route, 'm1');
    $id2 = $producer->publish($route, 'm2');
    $id3 = $producer->publish($route, 'm3');
    ok(str_contains($id1, '-') && $id2 > $id1 && $id3 > $id2, 'publish returns monotonic stream ids');

    try {
        $producer->publish($route, 'm4');
        ok(false, 'publish at cap blocks then throws QueueFullException');
    } catch (QueueFullException $e) {
        ok($e->route === $route && $e->xlen === 3, 'publish at cap blocks then throws QueueFullException');
    }

    $manualId = $redis->xAdd($key, '*', ['p', json_encode(['uuid' => 'manual'])]);
    try {
        $producer->publish($route, 'm5');
        ok(false, 'manual XADD also counts against cap');
    } catch (QueueFullException) {
        ok(true, 'manual XADD also counts against cap');
    }
    $redis->xDel($key, [$manualId, $id1]);

    $id5 = $producer->publish($route, 'm5');
    ok(str_contains($id5, '-') && (int) $redis->xLen($key) === 3, 'cap frees up after XDEL');

    cleanup($redis, [$key]);
}

function sectionConsume(\Redis $redis): void
{
    section('consume');
    $route = 't.cons.' . uniqid();
    $broker = brokerWith();
    $producer = $broker->producer(['publishTimeoutMs' => 300, 'backoffBaseMs' => 10]);
    $key = $broker->queueKey($route);

    for ($i = 0; $i < 5; $i++) {
        $producer->publish($route, 'm' . $i);
    }
    $got = [];
    $consumer = $broker->consumer([
        'handlers' => [$route => function (string $body, array $envelope) use (&$got): void {
            $got[] = $body;
        }],
        'blockMs' => 300,
    ]);
    drain($consumer);

    ok($got === ['m0', 'm1', 'm2', 'm3', 'm4'], 'consumer drains one batch in FIFO order');
    ok((int) $redis->xLen($key) === 0, 'stream shrank to zero (XACK+XDEL pairing)');
    ok(pendingCount($redis, $key) === 0, 'PEL empty after ack');
    ok($broker->depth($route) === ['waiting' => 0, 'inFlight' => 0, 'dlq' => 0], 'depth reports empty');

    cleanup($redis, [$key]);
}

function sectionRetry(\Redis $redis): void
{
    section('retry');
    $route = 't.retry.' . uniqid();
    $broker = brokerWith(['maxLen' => 10, 'dlq' => true]);
    $producer = $broker->producer(['publishTimeoutMs' => 300, 'backoffBaseMs' => 10]);
    $key = $broker->queueKey($route);

    $attempts = 0;
    $consumer = $broker->consumer([
        'handlers' => [$route => function () use (&$attempts): void {
            $attempts++;
            throw new RuntimeException('boom-' . $attempts);
        }],
        'blockMs' => 200,
        'leaseMs' => 1_000,
    ]);
    $producer->publish($route, 'x');
    drain($consumer, 50);

    ok($attempts === 3, 'handler ran exactly retries(3) times, got ' . $attempts);
    ok((int) $redis->xLen($key) === 0, 'retry re-enqueues drained out of main stream');

    $dlq = $broker->dlqKey($route);
    $entries = $redis->xRange($dlq, '-', '+', 10);
    ok(is_array($entries) && count($entries) === 1, 'dead-letter entry exists');
    if (is_array($entries) && count($entries) === 1) {
        $env = Envelope::decode((string) (array_values($entries)[0]['p'] ?? ''));
        ok($env->attempt === 3 && str_contains((string) $env->lastError, 'boom-3'), 'DLQ envelope carries attempt 3 + lastError');
    }

    cleanup($redis, [$key, $dlq]);
}

function sectionDlqOff(\Redis $redis): void
{
    section('dlqoff');
    $route = 't.dlqoff.' . uniqid();
    $broker = brokerWith();
    $producer = $broker->producer(['publishTimeoutMs' => 300, 'backoffBaseMs' => 10]);
    $key = $broker->queueKey($route);

    $consumer = $broker->consumer([
        'handlers' => [$route => static function (): void {
            throw new RuntimeException('no retries paid off');
        }],
        'blockMs' => 200,
        'leaseMs' => 1_000,
    ]);
    $producer->publish($route, 'x');
    drain($consumer, 20);

    ok((int) $redis->xLen($key) === 0, 'dlq off: exhausted message dropped from stream');
    ok($redis->rawCommand('EXISTS', $broker->dlqKey($route)) === 0, 'dlq off: no DLQ stream created');

    cleanup($redis, [$key]);
}

function sectionReclaim(\Redis $redis): void
{
    section('reclaim');
    $route = 't.recl.' . uniqid();
    $broker = brokerWith();
    $producer = $broker->producer(['publishTimeoutMs' => 300, 'backoffBaseMs' => 10]);
    $key = $broker->queueKey($route);

    $producer->publish($route, 'orphan');
    ensureGroupRaw($redis, $key);
    $ghost = $redis->xReadGroup('workers', 'ghost-consumer', [$key => '>'], 10, null);
    ok(is_array($ghost) && is_array($ghost[$key] ?? null) && count($ghost[$key]) === 1, 'message read raw by a consumer that never acks');

    ok(pendingCount($redis, $key) === 1, 'orphan sits in PEL (the message lock)');
    usleep(700_000); // > leaseMs (500ms)

    $got = [];
    $consumer = $broker->consumer([
        'handlers' => [$route => function (string $body) use (&$got): void {
            $got[] = $body;
        }],
        'blockMs' => 300,
        'leaseMs' => 500,
        'reclaimEveryMs' => 10_000,
        'consumerName' => 'live',
    ]);
    $consumer->once();

    ok($got === ['orphan'], 'live consumer claimed the stale lease (XAUTOCLAIM)');
    ok(pendingCount($redis, $key) === 0, 'PEL cleared after claim + ack');
    ok((int) $redis->xLen($key) === 0, 'orphaned entry removed after processing');

    cleanup($redis, [$key]);
}

function sectionDepth(\Redis $redis): void
{
    section('depth');
    $route = 't.depth.' . uniqid();
    $broker = brokerWith();
    $producer = $broker->producer(['publishTimeoutMs' => 300, 'backoffBaseMs' => 10]);
    $key = $broker->queueKey($route);

    for ($i = 0; $i < 4; $i++) {
        $producer->publish($route, 'd' . $i);
    }
    ensureGroupRaw($redis, $key);
    $redis->xReadGroup('workers', 'ghost-consumer', [$key => '>'], 2, null);
    ok($broker->depth($route) === ['waiting' => 2, 'inFlight' => 2, 'dlq' => 0], 'depth: waiting/inFlight split');

    $route2 = 't.depthdlq.' . uniqid();
    $broker2 = brokerWith(['retries' => 1, 'dlq' => true]);
    (brokerWith(['retries' => 1, 'dlq' => true]))->producer(['publishTimeoutMs' => 300, 'backoffBaseMs' => 10])
        ->publish($route2, 'dd');
    $c2 = $broker2->consumer([
        'handlers' => [$route2 => static function (): void {
            throw new RuntimeException('dying');
        }],
        'blockMs' => 200,
        'leaseMs' => 1_000,
    ]);
    drain($c2, 10);
    ok($broker2->depth($route2) === ['waiting' => 0, 'inFlight' => 0, 'dlq' => 1], 'depth: dead-letter counted, stream empty');

    cleanup($redis, [$key, $broker2->queueKey($route2), $broker2->dlqKey($route2)]);
}

function sectionDedupe(\Redis $redis): void
{
    section('dedupe');
    $broker = brokerWith(['maxLen' => 10, 'retries' => 3, 'dlq' => true]);
    $producer = $broker->producer(['publishTimeoutMs' => 300, 'backoffBaseMs' => 10]);

    // (a) fresh message handled once; (b) duplicate delivery of the started attempt -> skipped
    $route = 't.dedupe.' . uniqid();
    $calls = 0;
    $lastEnvelope = null;
    $consumer = $broker->consumer([
        'handlers' => [$route => function (string $body, array $envelope) use (&$calls, &$lastEnvelope): void {
            $calls++;
            $lastEnvelope = $envelope;
        }],
        'blockMs' => 200,
        'leaseMs' => 1_000,
        'dedupeTtlSec' => 60,
    ]);
    $producer->publish($route, 'once');
    drain($consumer, 5);
    ok($calls === 1, 'dedupe: fresh message handled once');

    $key = $broker->queueKey($route);
    $redis->xAdd($key, '*', ['p' => json_encode($lastEnvelope)]); // same uuid, attempt 1 — like crashed-before-ack redelivery / re-publish
    drain($consumer, 5);
    ok($calls === 1, 'dedupe: duplicate delivery of a started attempt is skipped');
    ok((int) $redis->xLen($key) === 0, 'dedupe: duplicate acked out of the stream');

    // (c) a FAILED attempt must not block its own retry (marker holds highest started attempt)
    $route2 = 't.dedupe.retry.' . uniqid();
    $attempts = 0;
    $lastAttemptEnvelope = null;
    $consumer2 = $broker->consumer([
        'handlers' => [$route2 => function (string $body, array $envelope) use (&$attempts, &$lastAttemptEnvelope): void {
            $attempts++;
            $lastAttemptEnvelope = $envelope;
            if ($envelope['attempt'] < 2) {
                throw new RuntimeException('fail-every-first-attempt');
            }
        }],
        'blockMs' => 200,
        'leaseMs' => 1_000,
        'dedupeTtlSec' => 60,
    ]);
    $producer->publish($route2, 'retryable');
    drain($consumer2, 30);
    ok($attempts === 2, 'dedupe: failed attempt does not block its retry, got ' . $attempts);

    $redis->xAdd($broker->queueKey($route2), '*', ['p' => json_encode($lastAttemptEnvelope)]); // attempt-2 duplicate after success
    drain($consumer2, 5);
    ok($attempts === 2, 'dedupe: attempt-2 duplicate skipped after success');

    cleanup($redis, [$key, $broker->queueKey($route2), $broker->dlqKey($route2)]);
}

function bulkheadChild(string $logFile): void
{
    $bulkhead = Bulkhead::create(1);
    $fh = fopen($logFile, 'a');
    for ($i = 0; $i < 2; $i++) {
        $bulkhead->execute(static function () use ($fh): void {
            fwrite($fh, 'start ' . round(microtime(true) * 1000) . "\n");
            usleep(120_000);
            fwrite($fh, 'end ' . round(microtime(true) * 1000) . "\n");
        });
        usleep(50_000);
    }
    fclose($fh);
}

function sectionBulkhead(): void
{
    section('bulkhead');
    $logFile = sys_get_temp_dir() . '/bulkhead_' . uniqid() . '.log';
    $procs = [];
    foreach ([1, 2] as $i) {
        $cmd = PHP_BINARY . ' ' . escapeshellarg(__FILE__) . ' bulkhead-child ' . escapeshellarg($logFile);
        $pipes = [];
        $proc = proc_open($cmd, [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $pipes);
        if (!is_resource($proc)) {
            ok(false, 'bulkhead: failed to spawn child ' . $i);

            return;
        }
        fclose($pipes[0]);
        $procs[] = [$proc, $pipes];
    }
    $startMs = round(microtime(true) * 1000);
    foreach ($procs as $i => [$proc, $pipes]) {
        $stdout = (string) stream_get_contents($pipes[1]);
        fclose($pipes[1]);
        fclose($pipes[2]);
        $exit = proc_close($proc);
        ok($exit === 0 && $stdout === '', 'bulkhead: child ' . ($i + 1) . ' exited cleanly');
    }
    $wallMs = round(microtime(true) * 1000) - $startMs;

    $events = [];
    foreach (file($logFile, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: [] as $line) {
        $events[] = $line;
    }
    unlink($logFile);
    ok(count($events) === 8, 'bulkhead: 2 children × 2 critical sections logged, got ' . count($events));

    // Walk the serialized intervals: depth must never exceed 1 (only one publisher inside).
    $depthNow = 0;
    $maxDepth = 0;
    usort($events, static fn (string $a, string $b): int => (float) (explode(' ', $a)[1] ?? 0) <=> (float) (explode(' ', $b)[1] ?? 0));
    foreach ($events as $event) {
        $delta = str_starts_with($event, 'start') ? 1 : -1;
        $depthNow += $delta;
        $maxDepth = max($maxDepth, $depthNow);
    }
    ok($maxDepth === 1 && $depthNow === 0, 'bulkhead: critical sections never overlapped');

    ok($wallMs >= 390, 'bulkhead: holds serialized by maxPublishers=1 (wall ' . $wallMs . 'ms >= ~440ms expected)');
}

function sectionOutbox(\Redis $redis): void
{
    section('outbox');
    $env = loadEnvFile(__DIR__ . '/.env'); // package-local copy of the repo .env
    $port = $env['DB_PORT'] ?? '3307';
    $db = $env['DB_DATABASE'] ?? 'nibras_test';
    $user = $env['DB_USERNAME'] ?? 'fruser';
    $pass = $env['DB_PASSWORD'] ?? '';
    try {
        $pdo = new PDO(
            "mysql:host=127.0.0.1;port={$port};dbname={$db}",
            $user,
            $pass,
            [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION, PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC],
        );
    } catch (PDOException $e) {
        echo "SKIP outbox: mysql unavailable ({$e->getMessage()})\n";

        return;
    }
    $pdo->exec(<<<'SQL'
        CREATE TABLE IF NOT EXISTS redis_outbox (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            route VARCHAR(255) NOT NULL,
            body LONGBLOB NOT NULL,
            status ENUM('pending', 'published') NOT NULL DEFAULT 'pending',
            created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
            published_at TIMESTAMP(3) NULL DEFAULT NULL,
            INDEX idx_status_id (status, id)
        ) ENGINE = InnoDB;
        SQL);

    $route = 't.outbox.' . uniqid();
    $pdo->exec('DELETE FROM redis_outbox'); // claimUnpublished spans routes: drop leftovers from earlier runs
    $broker = brokerWith(['maxLen' => 10]);
    $store = new DbOutbox($pdo);
    $relay = new OutBoxWorker($broker, $store, ['publishTimeoutMs' => 500]);
    $key = $broker->queueKey($route);

    // committed transaction -> 2 rows; rolled-back transaction -> nothing
    $pdo->beginTransaction();
    $store->enqueue($route, 'o1');
    $store->enqueue($route, 'o2');
    $pdo->commit();
    $pdo->beginTransaction();
    $store->enqueue($route, 'o3');
    $pdo->rollBack();

    $published = $relay->runOnce();
    ok($published === 2, 'outbox: relay published the committed rows only, got ' . $published);
    $bodies = [];
    foreach ($redis->xRange($key, '-', '+', 10) ?: [] as $entry) {
        $bodies[] = Envelope::decode((string) $entry['p'])->body;
    }
    ok($bodies === ['o1', 'o2'], 'outbox: bodies relayed in order');

    // at-least-once: unmark + wipe the stream, relay republishes
    $stmt = $pdo->prepare("UPDATE redis_outbox SET status = 'pending' WHERE route = ?");
    $stmt->execute([$route]);
    $redis->del($key);
    ok($relay->runOnce() === 2, 'outbox: unmarked rows are re-published on the next poll (at-least-once)');

    // back-pressure: relay stops the batch, rows stay pending
    $brokerFull = brokerWith(['maxLen' => 1]);
    $store->enqueue($route, 'bp');
    $relayFull = new OutBoxWorker($brokerFull, $store, ['publishTimeoutMs' => 400]);
    try {
        (brokerWith(['maxLen' => 1]))->producer(['publishTimeoutMs' => 400, 'backoffBaseMs' => 10])->publish($route, 'fill');
    } catch (QueueFullException) {
        // back-pressure is expected here; the point is that the relay must abort, not block
    }
    ok($relayFull->runOnce() === 0, 'outbox: full queue aborts the batch');
    $stmt = $pdo->prepare("SELECT COUNT(*) AS c FROM redis_outbox WHERE route = ? AND status = 'pending'");
    $stmt->execute([$route]);
    ok((int) ($stmt->fetch()['c'] ?? 0) === 1, 'outbox: pending row survives the aborted poll');

    $stmt = $pdo->prepare('DELETE FROM redis_outbox WHERE route = ?');
    $stmt->execute([$route]);
    cleanup($redis, [$key, $brokerFull->queueKey($route)]);
}

function sectionResilience(\Redis $redis): void
{
    // A1: run() must survive a non-connection QueueException (XGROUP on a
    // WRONGTYPE key), keep its breaker pause, and process once the key is sane.
    section('resilience');
    $route = 't.resil.' . uniqid();
    $broker = brokerWith();
    $key = $broker->queueKey($route);
    $doneKey = $key . ':done';
    $redis->set($key, 'junk-not-a-stream'); // WRONGTYPE trap

    $cmd = PHP_BINARY . ' ' . escapeshellarg(__FILE__) . ' run-probe ' . escapeshellarg($route);
    $pipes = [];
    $proc = proc_open($cmd, [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $pipes);
    if (!is_resource($proc)) {
        ok(false, 'resilience: failed to spawn consumer child');

        return;
    }
    fclose($pipes[0]);
    usleep(1_200_000); // first breaker pause is 1s: a dead child died inside the first ensureGroup
    $status = proc_get_status($proc);
    ok($status['running'] === true, 'resilience: run() survived the QueueException storm (child still alive)');

    $redis->del($key); // heal the route
    $broker->producer(['publishTimeoutMs' => 500, 'backoffBaseMs' => 10])->publish($route, 'after-outage');

    $processed = false;
    for ($i = 0; $i < 20; $i++) {
        if ($redis->get($doneKey) === 'after-outage') {
            $processed = true;
            break;
        }
        usleep(400_000); // child retries every 1s..4s under the breaker
    }
    ok($processed, 'resilience: consumer processed after the outage healed');
    $status = proc_get_status($proc);
    ok($status['running'] === true, 'resilience: run() kept looping after recovery');
    proc_terminate($proc);
    proc_close($proc);
    cleanup($redis, [$key, $doneKey]);
}

function sectionFailureLoss(\Redis $redis): void
{
    // A2: handler failure while the stream holds MORE entries than the cap
    // (external/manual XADDs) blocks the retry add -> FAIL_LUA returns DROP
    // with attempts left. Pre-fix that drop is silent; post-fix every DROP is
    // logged with its attempt info.
    section('failureloss');
    $route = 't.floss.' . uniqid();
    $broker = brokerWith(['maxLen' => 2]);
    $producer = $broker->producer(['publishTimeoutMs' => 300, 'backoffBaseMs' => 10]);
    $key = $broker->queueKey($route);
    $envelope = Envelope::publishNew($route, 'm1'); // attempt 1
    $redis->xAdd($key, '*', ['p' => $envelope->encode()]);
    // over-cap litter: external XADDs bypass the Lua gate, XLEN becomes 4
    foreach (['l1', 'l2', 'l3'] as $litter) {
        $litterEnvelope = new Envelope(
            uuid: uniqid('lit-'),
            route: $route,
            body: $litter,
            attempt: 3, // exhausted: drops itself at every pass
            producer: 'test',
            publishedAtMs: 0,
        );
        $redis->xAdd($key, '*', ['p' => $litterEnvelope->encode()]);
    }

    $prevLog = (string) ini_get('error_log');
    $logFile = sys_get_temp_dir() . '/rb_drop_' . uniqid() . '.log';
    ini_set('error_log', $logFile);
    $consumer = $broker->consumer([
        'handlers' => [$route => static function (): void {
            throw new RuntimeException('always fails');
        }],
        'blockMs' => 200,
        'leaseMs' => 1_000,
    ]);
    drain($consumer, 10);
    ini_set('error_log', $prevLog);

    $earlyAttemptDrops = 0;
    foreach (file($logFile, FILE_IGNORE_NEW_LINES) ?: [] as $line) {
        $line = (string) $line;
        if (str_contains($line, 'route=' . $route) && preg_match('/attempts=(\d+)/', $line, $m) && $m[1] < 3) {
            $earlyAttemptDrops++;
        }
    }
    unlink($logFile);
    ok($earlyAttemptDrops >= 1, 'failureLoss: blocked-retry DROP (attempts left) is logged, got ' . $earlyAttemptDrops);
    ok((int) $redis->xLen($key) === 0, 'failureLoss: stream drained afterwards');
    cleanup($redis, [$key]);
}

function sectionUtf8Body(\Redis $redis): void
{
    // A3: invalid-UTF-8 bodies must publish (substitute) instead of killing
    // the producing loop with a JsonException.
    section('utf8');
    $route = 't.utf8.' . uniqid();
    $broker = brokerWith();
    $key = $broker->queueKey($route);
    $producer = $broker->producer(['publishTimeoutMs' => 300, 'backoffBaseMs' => 10]);

    $body = "ok-\xB1\x31\xFF\xFE"; // invalid UTF-8 sequence
    try {
        $producer->publish($route, $body);
        ok(true, 'utf8: invalid-UTF-8 body published');
    } catch (\JsonException $e) {
        ok(false, 'utf8: invalid-UTF-8 body published (JsonException: ' . $e->getMessage() . ')');
    }

    $received = null;
    $consumer = $broker->consumer([
        'handlers' => [$route => function (string $body) use (&$received): void {
            $received = $body;
        }],
        'blockMs' => 200,
    ]);
    drain($consumer, 10);
    // each invalid byte becomes U+FFFD (3 UTF-8 bytes), so the received body is
    // longer than the sent one — assert prefix survived and nothing threw
    ok(is_string($received) && str_starts_with($received, 'ok-'), 'utf8: body survived the round trip (substituted)');
    ok((int) $redis->xLen($key) === 0, 'utf8: stream drained');
    cleanup($redis, [$key]);
}

function sectionVirginDepth(\Redis $redis): void
{
    // B probe: depth() on a route nobody ever consumed must not throw.
    section('virgin');
    $route = 't.virgin.' . uniqid();
    try {
        $depth = brokerWith()->depth($route);
        ok($depth === ['waiting' => 0, 'inFlight' => 0, 'dlq' => 0], 'virgin: depth() reports zeros for untouched route');
    } catch (RedisBroker\QueueException $e) {
        ok(false, 'virgin: depth() reports zeros for untouched route (threw: ' . $e->getMessage() . ')');
    }
}

function sectionGarbageDedupe(\Redis $redis): void
{
    // B: a corrupt br:seen:{uuid} marker must not wedge the message into an
    // endless fail loop; treat it as absent and overwrite.
    section('garbage');
    $broker = brokerWith(['retries' => 3]);
    $route = 't.garbage.' . uniqid();
    $key = $broker->queueKey($route);
    $envelope = Envelope::publishNew($route, 'polluted');
    $redis->xAdd($key, '*', ['p' => $envelope->encode()]);
    $redis->set('br:seen:' . $envelope->uuid, 'garbage'); // non-numeric marker

    $calls = 0;
    $consumer = $broker->consumer([
        'handlers' => [$route => function () use (&$calls): void {
            $calls++;
        }],
        'blockMs' => 200,
        'leaseMs' => 1_000,
        'dedupeTtlSec' => 60,
    ]);
    drain($consumer, 10);

    ok($calls === 1, 'garbage: corrupt dedupe marker treated as absent, handler ran once, got ' . $calls);
    ok((int) $redis->xLen($key) === 0, 'garbage: stream drained (no fail loop)');
    cleanup($redis, [$key, 'br:seen:' . $envelope->uuid]);
}

// ---------- runner ----------

$redis = (brokerWith())->connection()->redis();

$sections = ['publish', 'consume', 'retry', 'dlqoff', 'reclaim', 'depth', 'dedupe', 'bulkhead', 'outbox', 'resilience', 'failureloss', 'utf8', 'virgin', 'garbage'];
$section = $argv[1] ?? 'all';

if ($section === 'bulkhead-child') {
    bulkheadChild((string) ($argv[2] ?? '/tmp/bulkhead.log'));
    exit(0);
}

if ($section === 'run-probe') {
    // resilience-child: run() against a (possibly poisoned) route; marks handling in redis
    $probeRoute = (string) ($argv[2] ?? '');
    $probe = brokerWith();
    $probeRedis = $probe->connection()->redis();
    $probeKey = $probe->queueKey($probeRoute);
    $probe->consumer([
        'handlers' => [$probeRoute => static function (string $body) use ($probeRedis, $probeKey): void {
            $probeRedis->set($probeKey . ':done', $body);
        }],
        'blockMs' => 300,
    ])->run();
    exit(0);
}

$toRun = $section === 'all' ? $sections : [$section];
foreach ($toRun as $name) {
    match ($name) {
        'publish' => sectionPublish($redis),
        'consume' => sectionConsume($redis),
        'retry' => sectionRetry($redis),
        'dlqoff' => sectionDlqOff($redis),
        'reclaim' => sectionReclaim($redis),
        'depth' => sectionDepth($redis),
        'dedupe' => sectionDedupe($redis),
        'bulkhead' => sectionBulkhead(),
        'outbox' => sectionOutbox($redis),
        'resilience' => sectionResilience($redis),
        'failureloss' => sectionFailureLoss($redis),
        'utf8' => sectionUtf8Body($redis),
        'virgin' => sectionVirginDepth($redis),
        'garbage' => sectionGarbageDedupe($redis),
        default => print("unknown section: {$name}\n") && exit(2),
    };
}

echo "\n" . ($GLOBALS['failures'] === 0
    ? "ALL PASS ({$GLOBALS['passes']} checks)"
    : $GLOBALS['failures'] . ' FAILURES out of ' . ($GLOBALS['passes'] + $GLOBALS['failures'])) . "\n";
exit($GLOBALS['failures'] === 0 ? 0 : 1);
