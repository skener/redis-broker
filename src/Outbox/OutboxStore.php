<?php

declare(strict_types=1);

namespace RedisBroker\Outbox;

/**
 * Transactional outbox store. Producers enqueue() inside the same DB
 * transaction that does their business writes; a OutBoxWorker then publishes to
 * Redis. Delivery to Redis is at-least-once: if the relay crashes between
 * publish and markPublished, the row is re-published next poll — consumers
 * dedupe by envelope uuid when idempotency matters.
 */
interface OutboxStore
{
    /** Join the caller's transaction: insert the pending row, return its id. */
    public function enqueue(string $route, string $body): string;

    /**
     * Rows not yet published, oldest first.
     *
     * @return list<array{id: string, route: string, body: string}>
     */
    public function claimUnpublished(int $limit): array;

    /** @param list<string> $ids */
    public function markPublished(array $ids): void;
}
