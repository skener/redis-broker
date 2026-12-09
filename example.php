<?php

declare(strict_types=1);

// Broker usage examples. Run one case at a time (or all):
//   docker compose exec app-n php packages/redis-broker/example.php [case]
// Cases: produce consume dedupe dlq depth outbox | all
//
// Each case is self-contained and cleans up after itself; consumer cases use a
// drain driver (bounded once() calls) so the script always terminates — in
// production you would call $consumer->run() instead and let it loop forever.

require_once __DIR__ . '/vendor/autoload.php';

use RedisBroker\Broker;
use RedisBroker\Consumer;
use RedisBroker\Envelope;
use RedisBroker\QueueFullException;

function redisBroker(?array $options = []): Broker
{
    static $instance = null;
    if ($instance === null) {
        $instance = new Broker(
            [
                'host' => (string)$options['host'],
                'port' => (int)$options['port'],
                'database' => (int)$options['database'],
                'maxLen' => $options['maxLen'],
                'retries' => $options['retries'],
                'dlq' => $options['dlq']
            ] + $options
        );
    }
    return $instance;
}

$broker = redisBroker([
    'host' => '127.0.0.1',          // port 6379, db 0 by default
    'port' => 6379,
    'maxLen' => 10_000,             // per-route XLEN cap -> back-pressure
    'retries' => 3,                 // total attempts per message (first included)
    'dlq' => false,                 // true -> br:dlq:{route} on exhaustion
    'bulkheadMaxPublishers' => null,// int -> SysV semaphore caps concurrent producers
]);

$producer = $broker->producer(['publishTimeoutMs' => 30_000]);
for ($i = 1; $i <= 10; $i++) {
   $body = json_encode(['orderId' => $i, 'status' => 'new']);
   $producer->publish('orders.imported', $body);
   $producer->publish('orders.sent', $body);
}

$consumer = $broker->consumer([
   'handlers' => [
       'orders.imported' => function (string $body, array $envelope): void {
           // $envelope: uuid, route, body, attempt, producer, publishedAtMs
           var_dump($envelope['route'], $envelope['body'], $envelope['producer']);
       },
       'orders.sent' => function (string $body, array $envelope): void {
           // $envelope: uuid, route, body, attempt, producer, publishedAtMs
           var_dump($envelope['route'], $envelope['body'], $envelope['producer']);
       },
   ],
   'blockMs' => 5_000,       // XREADGROUP BLOCK — the wake mechanism
   'leaseMs' => 300_000,     // MUST exceed worst-case handler runtime
]);
$consumer->run();

// --- outbox demo  --------------------------------------------
// PDO with the app's transaction scope: local mysql-n (host network, creds from .env).
$env = [];
foreach (file(__DIR__ . '/.env', FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) as $line) {
    $line = trim($line);
    if ($line === '' || $line[0] === '#' || !str_contains($line, '=')) {
        continue;
    }
    [$k, $v] = explode('=', $line, 2);
    $env[trim($k)] = trim($v, "\"'");
}
$pdo = new PDO(
    sprintf('mysql:host=127.0.0.1;port=%s;dbname=%s', $env['DB_PORT'] ?? '3307', $env['DB_DATABASE'] ?? 'nibras_test'),
    $env['DB_USERNAME'] ?? 'nibras_test',
    $env['DB_PASSWORD'] ?? '',
    [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION, PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC],
);
//$pdo->exec(<<<'SQL'
//CREATE TABLE IF NOT EXISTS redis_outbox (
//    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
//    route VARCHAR(255) NOT NULL,
//    body LONGBLOB NOT NULL,
//    status ENUM('pending', 'published') NOT NULL DEFAULT 'pending',
//    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
//    published_at TIMESTAMP(3) NULL DEFAULT NULL,
//    INDEX idx_status_id (status, id)
//) ENGINE = InnoDB;
//SQL);
$pdo->exec('DELETE FROM redis_outbox');   // claimUnpublished spans routes: isolated demo

$store = new RedisBroker\Outbox\DbOutbox($pdo);

// rows inserted inside a COMMITTED transaction become publishable
$pdo->beginTransaction();
$store->enqueue('outbox.demo', json_encode(['invoice' => 'A-1']));
$store->enqueue('outbox.demo', json_encode(['invoice' => 'A-2']));
$pdo->commit();
//// a rolled-back transaction leaves nothing — the outbox shares the business write's txn
$pdo->beginTransaction();
$store->enqueue('outbox.demo', json_encode(['invoice' => 'GHOST']));
$pdo->rollBack();
//
$relay = new RedisBroker\Outbox\OutBoxWorker($broker, $store, ['publishTimeoutMs' => 5_000]);
$publishedRows = $relay->runOnce();       // one poll -> publish -> mark; runOnce returns the count, run() would loop forever
echo "published rows: {$publishedRows}\n";
echo "depth: " . json_encode($broker->depth('outbox.demo')) . "\n";
foreach ($broker->connection()->redis()->xRange($broker->queueKey('outbox.demo'), '-', '+', 10) as $id => $fields) {
    echo "stream $id -> " . RedisBroker\Envelope::decode($fields['p'])->body . "\n";
}
foreach ($pdo->query("SELECT id, status FROM redis_outbox WHERE route = 'outbox.demo'")->fetchAll() as $row) {
    echo "row {$row['id']} [{$row['status']}]\n";
}

// at-least-once: simulate a relay crash between publish and mark
$pdo->exec("UPDATE redis_outbox SET status = 'pending' WHERE route = 'outbox.demo'");
$broker->connection()->redis()->del($broker->queueKey('outbox.demo'));
echo "re-published after fake crash: " . $relay->runOnce() . "\n";

// cleanup for re-runs
$broker->connection()->redis()->del($broker->queueKey('outbox.demo'));
//$pdo->exec("DELETE FROM redis_outbox WHERE route = 'outbox.demo'");

