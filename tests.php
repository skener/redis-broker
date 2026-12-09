<?php

declare(strict_types=1);

/**
 * Redis broker e2e suite (CLI, hand-rolled; 36 checks).
 * Run one section or all:  docker compose exec app-n php packages/redis-broker/tests.php [section]
 * Sections: publish consume retry dlqoff reclaim depth dedupe bulkhead outbox | all
 * Self-contained: bootstraps from the package's own vendor/autoload.php.
 */
require_once __DIR__ . '/vendor/autoload.php';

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

// ---------- runner ----------

$redis = (brokerWith())->connection()->redis();

$sections = ['publish', 'consume', 'retry', 'dlqoff', 'reclaim', 'depth', 'dedupe', 'bulkhead', 'outbox'];
$section = $argv[1] ?? 'all';

if ($section === 'bulkhead-child') {
    bulkheadChild((string) ($argv[2] ?? '/tmp/bulkhead.log'));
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
        default => print("unknown section: {$name}\n") && exit(2),
    };
}

echo "\n" . ($GLOBALS['failures'] === 0
    ? "ALL PASS ({$GLOBALS['passes']} checks)"
    : $GLOBALS['failures'] . ' FAILURES out of ' . ($GLOBALS['passes'] + $GLOBALS['failures'])) . "\n";
exit($GLOBALS['failures'] === 0 ? 0 : 1);
