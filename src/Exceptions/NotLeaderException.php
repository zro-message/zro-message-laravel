<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Exceptions;

class NotLeaderException extends ZroException
{
    public function __construct(
        public readonly int $leaderId,
        public readonly string $leaderAddr,
    ) {
        parent::__construct("zromessage node is not leader (leader_id={$leaderId}, leader_addr={$leaderAddr})");
    }
}
