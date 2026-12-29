<?php

declare(strict_types=1);

namespace RedisBroker;

/**
 * Consuming side. The loop idles inside XREADGROUP ... BLOCK — Redis wakes it
 * when a new message arrives, no polling. Reading an entry puts it into the
 * group's pending list (PEL), which is the per-message lock; a crashed
 * consumer's entries are claimed back by XAUTOCLAIM once they idle past leaseMs.
 *
 * Delivery is at-least-once: a consumer that dies after the handler but before
 * ACK will have the message re-delivered.
 */
final class Consumer
{
    public const GROUP = 'workers';

    /**
     * KEYS[1] = stream; ARGV[1] = group, ARGV[2] = id.
     * ACK must be paired with XDEL: XACK alone never shrinks XLEN, and the
     * producer's back-pressure cap counts XLEN.
     */
    private const ACK_LUA = <<<'LUA'
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('XDEL', KEYS[1], ARGV[2])
return 1
LUA;

    /**
     * KEYS[1] = stream, KEYS[2] = DLQ stream; ARGV[1] = group, ARGV[2] = id,
     * ARGV[3] = retry envelope ("" = none), ARGV[4] = DLQ envelope ("" = none),
     * ARGV[5] = maxLen. One atomic script: XACK+XDEL, then re-add the retry at
     * the tail (or fall through to DLQ if the stream is at its cap), else
     * archive to DLQ, else drop.
     */
    private const FAIL_LUA = <<<'LUA'
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('XDEL', KEYS[1], ARGV[2])
if ARGV[3] ~= '' then
    if redis.call('XLEN', KEYS[1]) < tonumber(ARGV[5]) then
        local id = redis.call('XADD', KEYS[1], '*', 'p', ARGV[3])
        return 'RETRY:' .. id
    end
end
if ARGV[4] ~= '' then
    local id = redis.call('XADD', KEYS[2], '*', 'p', ARGV[4])
    return 'DLQ:' .. id
end
return 'DROP'
LUA;

    /**
     * Exactly-once reservation. KEYS[1] = br:seen:{uuid}; ARGV[1] = attempt,
     * ARGV[2] = TTL seconds. The marker value is the highest attempt number
     * already started for this uuid: SET NX wins for fresh deliveries, an
     * existing marker allows only strictly newer attempts (failed attempts
     * never block their retry), all atomic. A corrupt (non-numeric) marker is
     * treated as absent and overwritten instead of erroring the script.
     */
    private const DEDUPE_LUA = <<<'LUA'
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'EX', ARGV[2]) then
    return 1
end
local seen = redis.call('GET', KEYS[1])
local seenAttempt = tonumber(seen)
if seenAttempt and seenAttempt >= tonumber(ARGV[1]) then
    return 0
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return 1
LUA;

    /** @var array<string, callable(string, mixed[]): void> route => handler(body, envelope) */
    private readonly array $handlers;
    /** @var array<string, string> queue key => route */
    private readonly array $routesByKey;
    private readonly int $blockMs;
    private readonly int $batchSize;
    private readonly int $leaseMs;
    private readonly int $reclaimEveryMs;
    private readonly string $consumerName;
    /** Dedupe TTL seconds; 0 = off (at-least-once). >0: each (uuid, attempt) starts at most once. */
    private readonly int $dedupeTtlSec;
    /** @var array<string, true> routes whose consumer group we already ensured */
    private array $ensured = [];
    private ?int $lastReclaimMs = null;
    /** Circuit-breaker state: current outage pause in µs, null = circuit closed. */
    private ?int $breakerPauseMs = null;

    /**
     * @param array<string, callable(string, mixed[]): void> $handlers route => handler(body, envelope)
     */
    public function __construct(
        private readonly Connection $connection,
        private readonly Config $config,
        array $handlers,
        int $blockMs = 5_000,
        int $batchSize = 10,
        int $leaseMs = 300_000,
        int $reclaimEveryMs = 10_000,
        ?string $consumerName = null,
        int $dedupeTtlSec = 0,
    ) {
        if ($handlers === []) {
            throw new QueueException('handlers map must not be empty');
        }
        $this->handlers = $handlers;
        $this->blockMs = max(1, $blockMs);
        $this->batchSize = max(1, $batchSize);
        $this->leaseMs = max(1, $leaseMs);
        $this->reclaimEveryMs = max(0, $reclaimEveryMs);
        $this->consumerName = $consumerName ?? (gethostname() ?: 'host') . ':' . (getmypid() ?: 0);
        $this->dedupeTtlSec = max(0, $dedupeTtlSec);
        $routesByKey = [];
        foreach ($handlers as $route => $handler) {
            $routesByKey[$this->config->queueKey($route)] = (string) $route;
        }
        $this->routesByKey = $routesByKey;
    }

    /**
     * Main loop with a minimal circuit breaker: each consecutive Redis
     * connection failure doubles the pause (1s, 2s, 4s ... capped at 30s);
     * any successful iteration closes the circuit (null = closed). Recoverable
     * server-state errors (QueueException: -LOADING, -READONLY, WRONGTYPE and
     * friends) take the same path — the PEL keeps every re-startable message
     * safe, so retrying the iteration from zero is always sound. Redis client
     * and protocol bugs that stay fatal must NOT land here: those surface by
     * killing the loop on purpose.
     */
    public function run(): void
    {
        while (true) { // @phpstan-ignore while.alwaysTrue (daemon loop; the breaker paces it)
            try {
                $this->once();
                $this->breakerPauseMs = null;
            } catch (\RedisException | ConnectionLostException | QueueException $e) {
                $this->connection->reset();
                $this->breakerPauseMs = min(30_000_000, max(1_000_000, (int) (($this->breakerPauseMs ?? 500_000) * 2)));
                error_log(sprintf(
                    '[redis-broker] consumer: recoverable iteration error paused for %dms: %s',
                    intdiv($this->breakerPauseMs, 1000),
                    $e->getMessage(),
                ));
                usleep($this->breakerPauseMs);
            }
        }
    }

    /**
     * One iteration: claim stale leases (when due), then block-read one batch.
     * True when at least one message was dispatched. Exposed for tests/graceful stop.
     */
    public function once(): bool
    {
        if ($this->lastReclaimMs === null || $this->nowMs() - $this->lastReclaimMs >= $this->reclaimEveryMs) {
            $this->reclaim();
        }
        $streams = [];
        foreach (array_keys($this->handlers) as $route) {
            $this->ensureGroup((string) $route);
            $streams[$this->config->queueKey((string) $route)] = '>';
        }
        $result = $this->readGroup($streams);
        if (!is_array($result)) {                              // Reject a reply that is not an array
            return false;                                      // Signal failure to the caller
        }                                                      // End of the input guard
        $routes = $this->routesByKey;
        $processed = false;
        // Snapshot routes (copy-on-write), so dispatch() can't change this batch's routing
        foreach ($result as $key => $entries) {
            $route = $routes[(string) $key] ?? null;
            if ($route === null || !is_array($entries)) {
                continue;
            }
            foreach ($entries as $id => $fields) {
                $this->dispatch($route, (string) $id,is_array($fields) ? $fields : []); // End of the dispatch call
                $processed = true;
            }
        }
        return $processed;
    }

    /**
     * One entry from a stream: fields present => decode/dispatch, empty => ghost
     * (XDEL'd from the stream while still pending).
     * @param array<int|string, string> $fields
     */
    private function dispatch(string $route, string $id, array $fields): void
    {
        if ($fields === []) {
            // Ghost entry: XDEL'd from the stream while still pending — just clear the PEL slot.
            $this->ack($route, $id);

            return;
        }
        $raw = $fields['p'] ?? '';
        $envelope = null;
        try {
            $envelope = $raw !== '' ? Envelope::decode($raw) : null;
            if ($envelope === null) {
                throw new QueueException('missing envelope payload');
            }
            if ($this->dedupeTtlSec > 0 && !$this->claimAttempt($envelope)) {
                // duplicate delivery of an already-started attempt: ack without running
                $this->ack($route, $id);

                return;
            }
            ($this->handlers[$route])($envelope->body, $envelope->toArray());
        } catch (\Throwable $error) {
            $this->fail($route, $id, $envelope, $raw, $error);

            return;
        }
        $this->ack($route, $id);
    }

    /**
     * Exactly-once reservation for (uuid, attempt). True when this delivery may
     * run the handler; false when an equal or later attempt of the same uuid
     * already started (duplicate delivery -> skip). A failed attempt does not
     * block later attempts — the marker holds the highest attempt started.
     */
    private function claimAttempt(Envelope $envelope): bool
    {
        return (int) $this->connection->eval(
            self::DEDUPE_LUA,
            ['br:seen:' . $envelope->uuid],
            [(string) $envelope->attempt, (string) $this->dedupeTtlSec],
        ) === 1;
    }

    /** Handler failed (or payload corrupt): atomic XACK+XDEL, then retry-and/or-DLQ. */
    private function fail(string $route, string $id, ?Envelope $envelope, string $raw, \Throwable $error): void
    {
        $nextAttempt = ($envelope !== null ? $envelope->attempt : $this->config->retries) + 1;
        $canRetry = $envelope !== null && $nextAttempt <= $this->config->retries;
        $retryEnvelope = $envelope !== null && $canRetry ? $envelope->withRetry($error->getMessage())->encode() : '';
        // DLQ envelope always prepared when DLQ is on: the Lua degrades a capped
        // retry into a DLQ entry instead of losing the message.
        $dlqEnvelope = '';
        if ($this->config->dlq) {
            $base = $envelope ?? Envelope::publishNew($route, (string) json_encode($raw, JSON_INVALID_UTF8_SUBSTITUTE));
            $dlqEnvelope = $base->toDlq($error->getMessage())->encode();
        }
        $failOutcome = $this->connection->eval(
            self::FAIL_LUA,
            [$this->config->queueKey($route), $this->config->dlqKey($route)],
            [
                self::GROUP,
                $id,
                $retryEnvelope,
                $dlqEnvelope,
                (string) $this->config->maxLen,
            ],
        );
        // Every DROP is loud — with attempts left (retry blocked by a full
        // stream) or exhausted, DLQ on or off — so a silent loss is impossible.
        if (str_starts_with((string) $failOutcome, 'DROP')) {
            error_log(sprintf(
                '[redis-broker] message dropped: route=%s id=%s attempts=%d uuid=%s error=%s',
                $route,
                $id,
                $envelope !== null ? $envelope->attempt : $this->config->retries,
                $envelope !== null ? $envelope->uuid : 'unknown',
                $error->getMessage(),
            ));
        }
    }

    private function ack(string $route, string $id): void
    {
        $this->connection->eval(
            self::ACK_LUA,
            [$this->config->queueKey($route)],
            [self::GROUP, $id],
        );
    }

    private function ensureGroup(string $route): void
    {
        if (isset($this->ensured[$route])) {
            return;
        }
        $key = $this->config->queueKey($route);
        $redis = $this->connection->redis();
        $error = null;
        try {
            $created = $redis->xgroup('CREATE', $key, self::GROUP, '0', true);
            if (!$created) {
                $error = (string) $redis->getLastError();
            }
        } catch (\RedisException $e) {
            $error = $e->getMessage();
            if (!str_contains($error, 'BUSYGROUP')) {
                throw $e;
            }
        }
        if ($error !== null && $error !== '') {
            $redis->clearLastError();
            if (!str_contains($error, 'BUSYGROUP')) {
                throw new QueueException('xGroupCreate failed for route "' . $route . '": ' . $error);
            }
        }
        $this->ensured[$route] = true;
    }

    /** @param array<string, string> $streams queue key => '>'
     * @return mixed false on BLOCK expiry, else stream => id => fields */
    private function readGroup(array $streams): mixed
    {
        // A BLOCK longer than the socket read timeout aborts the read — stay ahead of it.
        $this->connection->setBlockingRead($this->blockMs);
        try {
            $result = $this->connection->redis()->xReadGroup(self::GROUP, $this->consumerName, $streams, $this->batchSize, $this->blockMs);
        } catch (\RedisException $e) {
            if (str_contains($e->getMessage(), 'NOGROUP')) {
                // stream was flushed away — recreate groups on the next iteration
                $this->ensured = [];

                return false;
            }
            throw $e;
        }
        if ($result === false) {
            $error = $this->connection->redis()->getLastError();
            if ($error !== null) {
                $this->connection->redis()->clearLastError();
                if (str_contains($error, 'NOGROUP')) {
                    $this->ensured = [];

                    return false;
                }
                throw new QueueException('xReadGroup failed: ' . $error);
            }

            return false; // BLOCK expiry without messages
        }

        return $result;
    }

    /** Unlock what a crashed consumer left in the PEL: XAUTOCLAIM entries idle > leaseMs. */
    private function reclaim(): void
    {
        $this->lastReclaimMs = $this->nowMs();
        $redis = $this->connection->redis();
        // Map phase: one XAUTOCLAIM round trip per route, entries flattened to items.
        $items = [];
        foreach (array_keys($this->handlers) as $route) {
            $route = (string) $route;
            $this->ensureGroup($route);
            $result = $redis->xautoclaim($this->config->queueKey($route), self::GROUP, $this->consumerName, $this->leaseMs, '0-0', $this->batchSize);
            if (!is_array($result) || !is_array($result[1] ?? null)) {
                continue;
            }
            foreach ($result[1] as $id => $fields) {   // pure map-phase transform, no side effects
                $items[] = [$route, (string) $id, is_array($fields) ? $fields : []];
            }
        }
        // Act phase: flat — no guards, no nesting here.
        foreach ($items as [$route, $id, $fields]) {
            $this->dispatch($route, $id, $fields);
        }
    }

    private function nowMs(): int
    {
        return (int) round(microtime(true) * 1000);
    }
}
