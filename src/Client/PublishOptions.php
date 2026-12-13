<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Client;

use ZroMessage\Laravel\Protocol\DeliveryTier;
use ZroMessage\Laravel\Protocol\UuidV7;

final class PublishOptions
{
    public const CATEGORY_BROADCAST = 0;
    public const CATEGORY_ONE_TO_ONE = 1;

    public function __construct(
        public int $maxConsumers = self::CATEGORY_ONE_TO_ONE,
        public int $deliverAtMs = 0,
        public DeliveryTier $tier = DeliveryTier::LocalWal,
        public int $priority = 0,
        public bool $crc = true,
        public ?UuidV7 $msgUuid = null,
        public ?int $originClusterId = null,
    ) {
    }

    public static function oneToOne(): self
    {
        return new self(maxConsumers: self::CATEGORY_ONE_TO_ONE);
    }

    public static function broadcast(): self
    {
        return new self(maxConsumers: self::CATEGORY_BROADCAST);
    }

    public static function maxConsumers(int $n): self
    {
        return new self(maxConsumers: max(0, $n));
    }

    public function withDelaySeconds(int|float $seconds): self
    {
        $clone = clone $this;
        if ($seconds > 0) {
            $clone->deliverAtMs = (int) floor((microtime(true) + $seconds) * 1000.0);
        } else {
            $clone->deliverAtMs = 0;
        }

        return $clone;
    }

    public function withDeliverAtMs(int $epochMs): self
    {
        $clone = clone $this;
        $clone->deliverAtMs = max(0, $epochMs);

        return $clone;
    }

    public function withTier(DeliveryTier $tier): self
    {
        $clone = clone $this;
        $clone->tier = $tier;

        return $clone;
    }

    public function withPriority(int $priority): self
    {
        $clone = clone $this;
        $clone->priority = max(0, min(7, $priority));

        return $clone;
    }

    public function withCrc(bool $enabled): self
    {
        $clone = clone $this;
        $clone->crc = $enabled;

        return $clone;
    }

    public function withUuid(UuidV7 $uuid): self
    {
        $clone = clone $this;
        $clone->msgUuid = $uuid;

        return $clone;
    }

    public function withOriginClusterId(int $clusterId): self
    {
        $clone = clone $this;
        $clone->originClusterId = $clusterId;

        return $clone;
    }
}
