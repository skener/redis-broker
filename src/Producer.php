<?php

declare(strict_types=1);

namespace RedisBroker;

/**
 * Publishing side. publish() is a single EVALSHA round trip; when the route
 * stream is at its cap the Lua returns FULL and the producer sleeps with
 * exponential backoff (+jitter) up to publishTimeoutMs before giving up —
 * that is the back-pressure: producers stop, they never overwrite or trim.
 */
final class Producer
{
    /**
     * KEYS[1] = stream; ARGV[1] = envelope json, ARGV[2] = maxLen.
     * Cap check + XADD is one atomic script: no race between check and add,
     * no producer can sneak past the cap.
     */
    private const PUBLISH_LUA = <<<'LUA'
local len = redis.call('XLEN', KEYS[1])
if len >= tonumber(ARGV[2]) then
    return {'FULL', tostring(len)}
end
local id = redis.call('XADD', KEYS[1], '*', 'p', ARGV[1])
return {'OK', id}
LUA;

    public function __construct(
        private readonly Connection $connection,
        private readonly Config $config,
        private readonly Bulkhead $bulkhead,
        private readonly int $publishTimeoutMs,
        private readonly int $backoffBaseMs,
        private readonly int $backoffMaxMs,
    ) {
    }

    /**
     * Add a message (envelope-wrapped body) to the route's stream; returns the new entry id.
     * Blocks under back-pressure until capacity frees up, else throws QueueFullException.
     */
    public function publish(string $route, string $body): string
    {
        $deadlineMs = $this->nowMs() + $this->publishTimeoutMs;
        $backoffMs = max(1, $this->backoffBaseMs);
        while (true) {
            [$status, $value] = $this->bulkhead->execute(
                fn (): array => $this->attemptPublish(Envelope::publishNew($route, $body)),
                // the semaphore wait shares the publish deadline: a wedged
                // publisher never holds back every other producer forever
                $this->publishTimeoutMs,
            );
            if ($status === 'OK' && is_string($value)) {
                return $value;
            }
            if ($this->nowMs() >= $deadlineMs) {
                throw new QueueFullException($route, is_numeric($value) ? (int) $value : -1);
            }
            $this->sleepBackoff($backoffMs);
            $backoffMs = min($backoffMs * 2, $this->backoffMaxMs);
        }
    }

    /** Best-effort pre-check used before expensive work: wait for capacity, true when free. */
    public function awaitCapacity(string $route, int $timeoutMs = 30_000): bool
    {
        $key = $this->config->queueKey($route);
        $deadlineMs = $this->nowMs() + $timeoutMs;
        $backoffMs = max(1, $this->backoffBaseMs);
        while (true) {
            $xlen = $this->connection->redis()->xLen($key);
            if (is_int($xlen) && $xlen < $this->config->maxLen) {
                return true;
            }
            if ($this->nowMs() >= $deadlineMs) {
                return false;
            }
            $this->sleepBackoff($backoffMs);
            $backoffMs = min($backoffMs * 2, $this->backoffMaxMs);
        }
    }

    /**
     * @return array{0: 'OK'|'FULL', 1: ?string} OK -> entry id; FULL -> observed xlen (null on OOM)
     */
    private function attemptPublish(Envelope $envelope): array
    {
        try {
            $result = $this->connection->eval(
                self::PUBLISH_LUA,
                [$this->config->queueKey($envelope->route)],
                [$envelope->encode(), (string) $this->config->maxLen],
            );
        } catch (\RedisException | QueueException $e) {
            // Redis under maxmemory+noeviction returns OOM — same reaction as back-pressure.
            if (!str_contains($e->getMessage(), 'OOM')) {
                throw $e;
            }

            return ['FULL', null];
        }
        if (is_array($result) && isset($result[0]) && in_array($result[0], ['OK', 'FULL'], true)) {
            return [
                (string) $result[0],
                isset($result[1]) && is_string($result[1]) ? $result[1] : null,
            ];
        }
        throw new QueueException('unexpected publish reply: ' . json_encode($result, JSON_PARTIAL_OUTPUT_ON_ERROR));
    }

    private function sleepBackoff(int $backoffMs): void
    {
        $jitter = max(1, (int) round($backoffMs / 4));
        usleep(max(1, $backoffMs + mt_rand(-$jitter, $jitter)) * 1000);
    }

    private function nowMs(): int
    {
        return (int) round(microtime(true) * 1000);
    }
}
