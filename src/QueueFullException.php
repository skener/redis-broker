<?php

declare(strict_types=1);

namespace RedisBroker;

/**
 * Thrown by Producer::publish() when the route stream stays at its XLEN cap
 * for the whole back-pressure window.
 */
final class QueueFullException extends QueueException
{
    public function __construct(
        public readonly string $route,
        public readonly int $xlen,
    ) {
        parent::__construct(sprintf('queue "%s" is full (xlen=%d)', $this->route, $this->xlen));
    }
}
