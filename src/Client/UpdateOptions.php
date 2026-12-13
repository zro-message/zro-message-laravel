<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Client;

final class UpdateOptions
{
    public function __construct(
        public ?int $deliverAtMs = null,
        public ?string $payload = null,
        public ?int $maxConsumers = null,
        public ?int $priority = null,
        public bool $ifUndeliveredOnly = false,
        public bool $crc = true,
    ) {
    }

    public static function create(): self
    {
        return new self();
    }

    public function withDelaySeconds(int|float $seconds): self
    {
        $clone = clone $this;
        $clone->deliverAtMs = $seconds > 0
            ? (int) floor((microtime(true) + $seconds) * 1000.0)
            : 0;

        return $clone;
    }

    public function withDeliverAtMs(int $epochMs): self
    {
        $clone = clone $this;
        $clone->deliverAtMs = max(0, $epochMs);

        return $clone;
    }

    public function withImmediate(): self
    {
        return $this->withDeliverAtMs(0);
    }

    public function withPayload(string $payload): self
    {
        $clone = clone $this;
        $clone->payload = $payload;

        return $clone;
    }

    public function withMaxConsumers(int $n): self
    {
        $clone = clone $this;
        $clone->maxConsumers = max(0, $n);

        return $clone;
    }

    public function withPriority(int $priority): self
    {
        $clone = clone $this;
        $clone->priority = max(0, min(7, $priority));

        return $clone;
    }

    public function onlyIfUndelivered(bool $flag = true): self
    {
        $clone = clone $this;
        $clone->ifUndeliveredOnly = $flag;

        return $clone;
    }
}
