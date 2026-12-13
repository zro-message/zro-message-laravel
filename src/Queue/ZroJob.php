<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Queue;

use Illuminate\Container\Container;
use Illuminate\Contracts\Queue\Job as JobContract;
use Illuminate\Queue\Jobs\Job;
use ZroMessage\Laravel\Client\ZroMessage;

/**
 * Laravel Queue Job wrapper around a delivered ZROv1 message.
 */
class ZroJob extends Job implements JobContract
{
    private int $attemptCount;

    public function __construct(
        Container $container,
        private readonly ZroQueue $zro,
        private readonly ZroMessage $message,
        string $connectionName,
        string $queue,
    ) {
        $this->container = $container;
        $this->connectionName = $connectionName;
        $this->queue = $queue;

        $decoded = json_decode($this->message->payload, true);
        $this->attemptCount = is_array($decoded) && isset($decoded['attempts'])
            ? max(1, (int) $decoded['attempts'])
            : 1;
    }

    /**
     * Returns the client-generated RFC 9562 UUIDv7 of this message.
     */
    public function getJobId(): string
    {
        return $this->message->msgUuid->toString();
    }

    public function getRawBody(): string
    {
        return $this->message->payload;
    }

    public function attempts(): int
    {
        return $this->attemptCount;
    }

    /**
     * Acknowledge the message on zromessage (`Opcode::Ack`).
     */
    public function delete(): void
    {
        parent::delete();
        $this->zro->ack($this->message);
    }

    /**
     * Release the job back to zromessage (`Opcode::Nack`) with optional Timing Wheel delay.
     *
     * @param \DateTimeInterface|\DateInterval|int $delay
     */
    public function release($delay = 0): void
    {
        parent::release($delay);
        $this->attemptCount++;
        $seconds = $this->secondsUntil($delay);
        $this->zro->nack($this->message, max(0, $seconds));
    }

    /**
     * Route the failed message to its Declarative DLQ (`dlq.<subject>`) via `Opcode::Term`
     * and invoke Laravel's standard failed-job handler.
     */
    public function fail($e = null): void
    {
        if (!$this->deleted && !$this->released) {
            $this->zro->term($this->message);
            $this->deleted = true;
        }
        parent::fail($e);
    }

    public function getZroMessage(): ZroMessage
    {
        return $this->message;
    }

    public function getZroQueue(): ZroQueue
    {
        return $this->zro;
    }
}
