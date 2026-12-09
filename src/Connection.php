<?php

declare(strict_types=1);

namespace RedisBroker;

/**
 * Thin phpredis wrapper: lazy connect with one retry, read-timeout that stays
 * ahead of XREADGROUP BLOCK, and EVALSHA with a single-shot EVAL fallback on
 * the NOSCRIPT error (phpredis reports that error either as false+lastError
 * or as RedisException depending on the call).
 */
final class Connection
{
    private ?\Redis $redis = null;
    /** @var array<string, string> Lua source -> SHA1; re-EVALed on NOSCRIPT if Redis restarted */
    private array $shaCache = [];
    private int $readTimeoutSec = 0;

    public function __construct(
        private readonly string $host,
        private readonly int $port,
        private readonly int $database,
    ) {
    }

    /** The socket is created lazily, so workers can be started while Redis is down. */
    public function redis(): \Redis
    {
        if ($this->redis === null) {
            $this->connect();
        }

        return $this->redis ?? throw new QueueException('not connected');
    }

    /** XREADGROUP BLOCK must be shorter than the socket read timeout. */
    public function setBlockingRead(int $blockMs): void
    {
        $seconds = intdiv($blockMs, 1000) + 2;
        if ($seconds === $this->readTimeoutSec) {
            return;
        }
        $this->readTimeoutSec = $seconds;
        $this->redis()->setOption(\Redis::OPT_READ_TIMEOUT, $seconds);
    }

    /** Drop the connection (consumer error recovery); next use reconnects lazily. */
    public function reset(): void
    {
        $redis = $this->redis;
        $this->redis = null;
        if ($redis !== null && $redis->isConnected()) {
            try {
                $redis->close();
            } catch (\RedisException) {
                // connection already gone — nothing to close
            }
        }
    }

    /**
     * Run one Lua script atomically. KEYS first, then ARGV values (all strings).
     *
     * @param list<string> $keys
     * @param list<string> $args
     */
    public function eval(string $lua, array $keys, array $args): mixed
    {
        $sha = $this->shaCache[$lua] ??= sha1($lua);
        $payload = array_merge($keys, $args);
        $redis = $this->redis();
        $numKeys = count($keys);
        try {
            $result = $redis->evalSha($sha, $payload, $numKeys);
            if ($result === false) {
                $error = (string) $redis->getLastError();
                $redis->clearLastError();
                if ($error === '' || !str_contains($error, 'NOSCRIPT')) {
                    throw new QueueException('redis lua error: ' . $error);
                }
                $result = $redis->eval($lua, $payload, $numKeys);
            }

            return $result;
        } catch (\RedisException $e) {
            if (str_contains($e->getMessage(), 'NOSCRIPT')) {
                return $redis->eval($lua, $payload, $numKeys);
            }
            throw $e;
        }
    }

    /**
     * Run commands in a single round-trip. [['xLen', [$key]], ['xPending', [$key, $group]]].
     *
     * @param list<array{string, list<mixed>}> $commands
     * @return list<mixed>
     */
    public function pipeline(array $commands): array
    {
        $pipe = $this->redis()->multi(\Redis::PIPELINE);
        foreach ($commands as [$method, $args]) {
            $pipe->{$method}(...$args);
        }
        $result = $pipe->exec();
        if ($result === false) {
            throw new QueueException('pipeline failed');
        }

        return $result;
    }

    private function connect(): void
    {
        if (!class_exists(\Redis::class)) {
            throw new QueueException('ext-redis (phpredis >= 6.3) is missing: install phpredis (e.g. php8.5-redis / pecl redis-6.3.0) or run inside the app-n container');
        }
        $redis = new \Redis();
        $lastError = null;
        $connected = false;
        for ($attempt = 0; $attempt < 2 && !$connected; $attempt++) {
            try {
                $connected = $redis->connect($this->host, $this->port, 2.0);
            } catch (\RedisException $e) {
                $lastError = $e->getMessage();
                usleep(100_000);
            }
        }
        if (!$connected) {
            throw new ConnectionLostException('redis connect failed: ' . ($lastError ?? 'unknown'));
        }
        if ($this->database !== 0) {
            $redis->select($this->database);
        }
        if ($this->readTimeoutSec > 0) {
            $redis->setOption(\Redis::OPT_READ_TIMEOUT, $this->readTimeoutSec);
        }
        $this->redis = $redis;
    }
}
