<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Client;

use ZroMessage\Laravel\Protocol\UuidV7;

final class ZroMessage
{
    public function __construct(
        public readonly UuidV7 $msgUuid,
        public readonly int $subjectId,
        public readonly int $subId,
        public readonly int $maxConsumers,
        public readonly int $deliverAtMs,
        public readonly string $payload,
        public readonly ?int $originClusterId = null,
    ) {
    }
}
