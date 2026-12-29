<?php

declare(strict_types=1);

namespace RedisBroker\Outbox;

/**
 * Database permanent event outbox storage.
 */
final class DbOutbox implements OutboxStore
{
    public function __construct(
        private readonly \PDO $pdo,
        private readonly string $table = 'redis_outbox',
    ) {
    }

    public function enqueue(string $route, string $body): string
    {
        $stmt = $this->pdo->prepare(
            "INSERT INTO {$this->table} (route, body, status) VALUES (?, ?, 'pending')"
        );
        $stmt->bindValue(1, $route, \PDO::PARAM_STR);
        $stmt->bindValue(2, $body, \PDO::PARAM_LOB);
        $stmt->execute();

        return (string) $this->pdo->lastInsertId();
    }

    /**
     * Rows are claimed under FOR UPDATE SKIP LOCKED inside a short transaction:
     * two workers (or a worker + a manual run) never hand out the same row, and
     * an InnoDB write-lock conflict is skipped instead of blocking.
     */
    public function claimUnpublished(int $limit): array
    {
        $this->pdo->beginTransaction();
        try {
            $stmt = $this->pdo->prepare(
                "SELECT id, route, body FROM {$this->table} WHERE status = 'pending' ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED"
            );
            $stmt->bindValue(1, max(1, $limit), \PDO::PARAM_INT);
            $stmt->execute();

            $rows = [];
            foreach ($stmt->fetchAll(\PDO::FETCH_ASSOC) as $row) {
                $rows[] = [
                    'id' => (string) $row['id'],
                    'route' => (string) $row['route'],
                    'body' => is_resource($row['body']) ? (string) stream_get_contents($row['body']) : (string) $row['body'],
                ];
            }
            $this->pdo->commit();

            return $rows;
        } catch (\Throwable $error) {
            if ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }
            throw $error;
        }
    }

    public function markPublished(array $ids): void
    {
        if ($ids === []) {
            return;
        }
        $placeholders = implode(',', array_fill(0, count($ids), '?'));
        $stmt = $this->pdo->prepare(
            "UPDATE {$this->table} SET status = 'published', published_at = UTC_TIMESTAMP(3) WHERE id IN ($placeholders)"
        );
        foreach ($ids as $i => $id) {
            $stmt->bindValue($i + 1, (string) $id, \PDO::PARAM_STR);
        }
        $stmt->execute();
    }
}
