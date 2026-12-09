<?php

declare(strict_types=1);

namespace RedisBroker;

/**
 * Immutable broker configuration. Keys are fixed ("br:q:{route}", "br:dlq:{route}")
 * — the stream name IS the routing key; everything else lives in the options here.
 */
final class Config
{
    public readonly string $host;
    public readonly int $port;
    public readonly int $database;
    /** Per-route XLEN cap. publish() applies back-pressure at >= this value. */
    public readonly int $maxLen;
    /** Total delivery attempts per message, first one included. */
    public readonly int $retries;
    /** When true, exhausted messages go to br:dlq:{route} instead of being dropped. */
    public readonly bool $dlq;
    /** SysV bulkhead cap on concurrent publishers per host/container. null = off. */
    public readonly ?int $bulkheadMaxPublishers;

    /** @param array<string, mixed> $options */
    public function __construct(array $options = [])
    {
        $this->host = (string) ($options['host'] ?? '127.0.0.1');
        $this->port = (int) ($options['port'] ?? 6379);
        $this->database = (int) ($options['database'] ?? 0);
        $this->maxLen = (int) ($options['maxLen'] ?? 10_000);
        $this->retries = (int) ($options['retries'] ?? 3);
        $this->dlq = (bool) ($options['dlq'] ?? false);
        $bulkhead = isset($options['bulkheadMaxPublishers']) ? (int) $options['bulkheadMaxPublishers'] : null;
        $this->bulkheadMaxPublishers = $bulkhead !== null && $bulkhead > 0 ? $bulkhead : null;

        if ($this->host === '') {
            throw new QueueException('host must not be empty');
        }
        if ($this->port < 1 || $this->port > 65535) {
            throw new QueueException('port must be within 1..65535');
        }
        if ($this->database < 0) {
            throw new QueueException('database must be >= 0');
        }
        if ($this->maxLen < 1) {
            throw new QueueException('maxLen must be >= 1');
        }
        if ($this->retries < 1) {
            throw new QueueException('retries must be >= 1');
        }
    }

    /** The stream name is the routing key: br:q:{route}. */
    public function queueKey(string $route): string
    {
        return 'br:q:' . $route;
    }

    /** Dead-letter stream for when dlq is enabled: br:dlq:{route}. */
    public function dlqKey(string $route): string
    {
        return 'br:dlq:' . $route;
    }
}
