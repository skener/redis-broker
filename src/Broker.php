<?php

declare(strict_types=1);

namespace RedisBroker;

/**
 * Facade with config & the shared Redis connection; hands out
 * producers/consumers and reports queue depth.
 */
final class Broker
{
    private ?Connection $connection = null;

    public readonly Config $config;

    /** @param Config|array<string, mixed> $options `new Broker(['host' => ..., 'maxLen' => ...])` or a prebuilt Config */
    public function __construct(Config | array $options)
    {
        $this->config = $options instanceof Config ? $options : new Config($options);
    }

    public function connection(): Connection
    {
        return $this->connection ??= new Connection($this->config->host, $this->config->port, $this->config->database);
    }

    public function queueKey(string $route): string
    {
        return $this->config->queueKey($route);
    }

    public function dlqKey(string $route): string
    {
        return $this->config->dlqKey($route);
    }

    /**
     * Producer options (all optional, milliseconds):
     *
     *   publishTimeoutMs — total time publish() may spend blocked under back-pressure
     *                      (route stream at its maxLen cap, or Redis returning OOM)
     *                      before it gives up and throws QueueFullException. The
     *                      caller decides what "producers stop" means for them.
     *                      Default: 30_000.
     *   backoffBaseMs    — the first pause once the route is found full. Each retry
     *                      doubles it (with ±25% jitter), pacing the retry loop
     *                      away from hammering Redis. Default: 50.
     *   backoffMaxMs     — ceiling for the pause between retries; once reached the
     *                      producer waits at most this long per attempt until the
     *                      publishTimeoutMs deadline. Default: 2_000.
     *
     * @param array<string, int> $options
     */
    public function producer(array $options = []): Producer
    {
        return new Producer(
            $this->connection(),
            $this->config,
            Bulkhead::create($this->config->bulkheadMaxPublishers),
            (int) ($options['publishTimeoutMs'] ?? 30_000),
            (int) ($options['backoffBaseMs'] ?? 50),
            (int) ($options['backoffMaxMs'] ?? 2_000),
        );
    }

    /**
     * $options['handlers'] is required, non-empty: route => callable(string $body, array $envelope): void.
     * Further options: blockMs (5000), batchSize (10), leaseMs (300000),
     * reclaimEveryMs (10000), consumerName (host:pid),
     * dedupeTtlSec (0 = off; >0 seconds = exactly-once reservation, see README
     * "Exactly-once processing").
     *
     * @param array<string, mixed> $options
     */
    public function consumer(array $options): Consumer
    {
        $handlers = $options['handlers'] ?? null;
        if (!is_array($handlers) || $handlers === []) {
            throw new QueueException('consumer options must include a non-empty "handlers" map (route => callable)');
        }
        foreach ($handlers as $route => $handler) {
            if (!is_string($route) || $route === '' || !is_callable($handler)) {
                throw new QueueException('each handler must be route(string) => callable, got "' . $route . '"');
            }
        }

        return new Consumer(
            $this->connection(),
            $this->config,
            $handlers,
            (int) ($options['blockMs'] ?? 5_000),
            (int) ($options['batchSize'] ?? 10),
            (int) ($options['leaseMs'] ?? 300_000),
            (int) ($options['reclaimEveryMs'] ?? 10_000),
            isset($options['consumerName']) && is_string($options['consumerName']) ? $options['consumerName'] : null,
            (int) ($options['dedupeTtlSec'] ?? 0),
        );
    }

    /**
     * Queue depth for one route.
     *
     * @return array{waiting: int, inFlight: int, dlq: int}
     */
    public function depth(string $route): array
    {
        [$streamLen, $pending, $dlqLen] = $this->connection()->pipeline([
            ['xLen', [$this->queueKey($route)]],
            ['xPending', [$this->queueKey($route), Consumer::GROUP]],
            ['xLen', [$this->dlqKey($route)]],
        ]);

        // phpredis xPending summary shape: [0] => pending count, [1] => min id, [2] => max id, [3] => consumers
        $inFlight = is_array($pending) && isset($pending[0]) && is_int($pending[0]) && is_int($streamLen)
            ? min($pending[0], $streamLen)
            : 0;

        return [
            'waiting' => max(0, (int) $streamLen - $inFlight),
            'inFlight' => $inFlight,
            'dlq' => is_int($dlqLen) ? $dlqLen : 0,
        ];
    }
}
