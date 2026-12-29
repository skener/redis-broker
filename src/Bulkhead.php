<?php

declare(strict_types=1);

namespace RedisBroker;

/**
 * Bulkhead against Redis resource exhaustion: caps how many producer threads
 * on this host/container may talk to Redis at the same time.
 *
 * Uses a SysV semaphore (shared across all processes in the container; note
 * network_mode: "host" shares the network, not IPC — one semaphore set per
 * container is the intended scope). SEM_UNDO releases the slot when a process
 * dies, including kill -9. Disabled (null) when bulkheadMaxPublishers is not set.
 */
final class Bulkhead
{
    private ?\SysvSemaphore $semaphore = null;

    private function __construct(?\SysvSemaphore $semaphore)
    {
        $this->semaphore = $semaphore;
    }

    public static function create(?int $maxPublishers): self
    {
        if ($maxPublishers === null) {
            return new self(null);
        }
        if (!function_exists('sem_get')) {
            throw new QueueException('ext-sysvsem required when bulkheadMaxPublishers is set');
        }
        $key = ftok(__DIR__, 'R');
        if ($key === -1) {
            throw new QueueException('ftok() failed for bulkhead semaphore key');
        }
        $semaphore = sem_get($key, $maxPublishers, 0o666, true);
        if ($semaphore === false) {
            throw new QueueException("sem_get() failed (key=$key, maxPublishers=$maxPublishers)");
        }

        return new self($semaphore);
    }

    /**
     * Acquire a slot for the duration of $fn, release in finally.
     * $acquireTimeoutMs bounds the wait: null keeps the legacy blocking
     * acquire, a positive value polls non-blockingly and throws QueueException
     * when no slot frees up in time (a wedged publisher must not deadlock
     * every other producer on the host).
     */
    public function execute(\Closure $fn, ?int $acquireTimeoutMs = null): mixed
    {
        if ($this->semaphore === null) {
            return $fn();
        }
        if ($acquireTimeoutMs === null || $acquireTimeoutMs < 1) {
            if (!sem_acquire($this->semaphore)) {
                throw new QueueException('sem_acquire() failed');
            }
        } else {
            $deadlineUs = microtime(true) * 1_000_000 + $acquireTimeoutMs * 1000;
            while (!sem_acquire($this->semaphore, true)) {
                if (microtime(true) * 1_000_000 >= $deadlineUs) {
                    throw new QueueException("bulkhead: no publisher slot acquired within {$acquireTimeoutMs}ms");
                }
                usleep(5_000);
            }
        }
        try {
            return $fn();
        } finally {
            sem_release($this->semaphore);
        }
    }
}
