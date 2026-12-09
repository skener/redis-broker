<?php

declare(strict_types=1);

namespace RedisBroker\Outbox;

use RedisBroker\Broker;
use RedisBroker\QueueFullException;

/**
 * Handles outbox pending rows to Redis.
 * on back-pressure (QueueFullException) it aborts the batch — rows stay
 * [APP->storeOutbox(events)] $this->worker->forever loop → poll pending rows → publish each to Redis → flip status to published
 */
final class OutBoxWorker
{
    private readonly int $batchSize;
    private readonly int $pollMs;
    /** @var array<string, int> passed to producer() — e.g. publishTimeoutMs for tests */
    private readonly array $producerOptions;

    /**
     * @param array<string, int> $options batchSize (50), pollMs (1000), publishTimeoutMs (30000)
     */
    public function __construct(
        private readonly Broker $broker,
        private readonly OutboxStore $store,
        array $options = [],
    ) {
        $this->batchSize = max(1, (int) ($options['batchSize'] ?? 50));
        $this->pollMs = max(1, (int) ($options['pollMs'] ?? 1_000));
        $this->producerOptions = isset($options['publishTimeoutMs']) ? ['publishTimeoutMs' => (int) $options['publishTimeoutMs']] : [];
    }

    public function run(): void
    {
        for (;;) {
            if ($this->runOnce() === 0) {
                usleep($this->pollMs * 1000);
            }
        }
    }

    /** Publish one batch; returns how many rows were published + marked. */
    public function runOnce(): int
    {
        $producer = isset($this->producerOptions['publishTimeoutMs'])
            ? $this->broker->producer($this->producerOptions)
            : $this->broker->producer();
        $publishedIds = [];
        foreach ($this->store->claimUnpublished($this->batchSize) as $row) {
            try {
                $producer->publish($row['route'], $row['body']);
            } catch (QueueFullException) {
                break; // back-pressure: leave the rest pending for the next poll
            }
            $publishedIds[] = $row['id'];
        }
        $this->store->markPublished($publishedIds);

        return count($publishedIds);
    }
}
