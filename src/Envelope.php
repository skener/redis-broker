<?php

declare(strict_types=1);

namespace RedisBroker;

/**
 * The single JSON payload field stored in a stream entry (field name "p").
 * The uuid stays constant across retry re-enqueues, so consumers can dedupe
 * by it if they need idempotency.
 */
final class Envelope
{
    public function __construct(
        public readonly string $uuid,
        public readonly string $route,
        public readonly string $body,
        public readonly int $attempt,
        public readonly string $producer,
        public readonly int $publishedAtMs,
        public readonly ?string $lastError = null,
        public readonly ?int $failedAtMs = null,
    ) {
    }

    public static function publishNew(string $route, string $body): self
    {
        return new self(
            uuid: self::uuid4(),
            route: $route,
            body: $body,
            attempt: 1,
            producer: (gethostname() ?: 'host') . ':' . (getmypid() ?: 0),
            publishedAtMs: self::nowMs(),
        );
    }

    /** Message failed attempt N: re-enqueued at the tail as attempt N+1, same uuid. */
    public function withRetry(string $lastError): self
    {
        return new self(
            $this->uuid, $this->route, $this->body, $this->attempt + 1,
            $this->producer, $this->publishedAtMs, $lastError,
        );
    }

    /** Message exhausted its attempts: archive copy for br:dlq:{route}. */
    public function toDlq(string $lastError): self
    {
        return new self(
            $this->uuid, $this->route, $this->body, $this->attempt,
            $this->producer, $this->publishedAtMs, $lastError, self::nowMs(),
        );
    }

    public function encode(): string
    {
        return json_encode(
            [
                'uuid' => $this->uuid,
                'route' => $this->route,
                'body' => $this->body,
                'attempt' => $this->attempt,
                'producer' => $this->producer,
                'publishedAtMs' => $this->publishedAtMs,
                'lastError' => $this->lastError,
                'failedAtMs' => $this->failedAtMs,
            ],
            // Bodies are opaque strings: substitute illegal UTF-8 so one bad
            // body can never throw out of publish() and wedge the producer...
            // truncation only ever affects the body itself.
            JSON_THROW_ON_ERROR | JSON_INVALID_UTF8_SUBSTITUTE | JSON_PARTIAL_OUTPUT_ON_ERROR,
        );
    }

    /** @return array{uuid: string, route: string, body: string, attempt: int, producer: string, publishedAtMs: int} */
    public function toArray(): array
    {
        return [
            'uuid' => $this->uuid,
            'route' => $this->route,
            'body' => $this->body,
            'attempt' => $this->attempt,
            'producer' => $this->producer,
            'publishedAtMs' => $this->publishedAtMs,
        ];
    }

    public static function decode(string $json): self
    {
        try {
            $data = json_decode($json, true, 8, JSON_THROW_ON_ERROR);
        } catch (\JsonException $e) {
            throw new QueueException('bad envelope json: ' . $e->getMessage(), previous: $e);
        }
        if (!is_array($data) || !isset($data['uuid'], $data['route'], $data['body'], $data['attempt'])) {
            throw new QueueException('bad envelope: missing required fields');
        }

        return new self(
            (string) $data['uuid'],
            (string) $data['route'],
            (string) $data['body'],
            (int) $data['attempt'],
            (string) ($data['producer'] ?? ''),
            (int) ($data['publishedAtMs'] ?? 0),
            isset($data['lastError']) && is_string($data['lastError']) ? $data['lastError'] : null,
            isset($data['failedAtMs']) && is_int($data['failedAtMs']) ? $data['failedAtMs'] : null,
        );
    }

    private static function uuid4(): string
    {
        $bytes = random_bytes(16);
        $bytes[6] = chr((ord($bytes[6]) & 0x0f) | 0x40);
        $bytes[8] = chr((ord($bytes[8]) & 0x3f) | 0x80);

        return vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split(bin2hex($bytes), 4));
    }

    private static function nowMs(): int
    {
        return (int) round(microtime(true) * 1000);
    }
}
