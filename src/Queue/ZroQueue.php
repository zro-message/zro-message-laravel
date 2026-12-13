<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Queue;

use DateInterval;
use DateTimeInterface;
use Illuminate\Contracts\Queue\Job as JobContract;
use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Queue\Queue;
use ZroMessage\Laravel\Client\PublishOptions;
use ZroMessage\Laravel\Client\UpdateOptions;
use ZroMessage\Laravel\Client\ZroClient;
use ZroMessage\Laravel\Client\ZroMessage;
use ZroMessage\Laravel\Exceptions\NotLeaderException;
use ZroMessage\Laravel\Protocol\DeliveryTier;
use ZroMessage\Laravel\Protocol\UuidV7;

/**
 * Laravel Queue driver backed by zromessage (ZROv1).
 *
 * Compatible with standard Laravel `queue:work`, `dispatch()->delay(...)`, `Bus::batch()`,
 * `$tries`, `$backoff`, `failed_jobs`, and drop-in migration from `vyuldashev/laravel-queue-rabbitmq`.
 */
class ZroQueue extends Queue implements QueueContract
{
    /** @var array<string, int> Map of subscribed subject => subId */
    private array $subscribedSubjects = [];

    public function __construct(
        private readonly ZroClient $client,
        private readonly string $defaultQueue = 'default',
        private readonly string $exchange = '',
        private readonly DeliveryTier $tier = DeliveryTier::LocalWal,
        private readonly bool $crc = true,
        private readonly int $creditWindow = 1024,
        private readonly float $popTimeout = 0.1,
        bool $dispatchAfterCommit = false,
    ) {
        $this->dispatchAfterCommit = $dispatchAfterCommit;
    }

    public function getClient(): ZroClient
    {
        return $this->client;
    }

    /**
     * Normalize a Laravel queue name (and optional RabbitMQ-style exchange prefix) to a ZROv1 subject.
     */
    public function getQueue(?string $queue): string
    {
        $q = ($queue !== null && $queue !== '') ? $queue : $this->defaultQueue;
        $q = str_replace(['/', ' ', ':'], '.', trim($q));
        if ($this->exchange !== '' && !str_starts_with($q, $this->exchange . '.')) {
            $ex = str_replace(['/', ' ', ':'], '.', trim($this->exchange));

            return "{$ex}.{$q}";
        }

        return $q;
    }

    public function size($queue = null): int
    {
        // ZROv1 does not require a blocking queue-depth RPC on the hot path.
        return 0;
    }

    public function push($job, $data = '', $queue = null): string
    {
        return $this->enqueueUsing(
            $job,
            $this->createPayload($job, $this->getQueue($queue), $data),
            $queue,
            null,
            fn (string $payload, ?string $queue): string => $this->pushRaw($payload, $queue)
        );
    }

    /**
     * @param array<string, mixed> $options
     */
    public function pushRaw($payload, $queue = null, array $options = []): string
    {
        $subject = $this->getQueue($queue);
        $uuid = isset($options['uuid']) && $options['uuid'] instanceof UuidV7
            ? $options['uuid']
            : UuidV7::now();

        $pubOpts = PublishOptions::oneToOne()
            ->withTier($this->tier)
            ->withCrc($this->crc)
            ->withUuid($uuid);

        if (isset($options['max_consumers'])) {
            $pubOpts = PublishOptions::maxConsumers((int) $options['max_consumers'])
                ->withTier($this->tier)
                ->withCrc($this->crc)
                ->withUuid($uuid);
        }
        if (isset($options['priority'])) {
            $pubOpts = $pubOpts->withPriority((int) $options['priority']);
        }
        if (isset($options['delay']) && (int) $options['delay'] > 0) {
            $pubOpts = $pubOpts->withDelaySeconds((int) $options['delay']);
        }
        if (isset($options['deliver_at_ms']) && (int) $options['deliver_at_ms'] > 0) {
            $pubOpts = $pubOpts->withDeliverAtMs((int) $options['deliver_at_ms']);
        }
        if (isset($options['origin_cluster_id'])) {
            $pubOpts = $pubOpts->withOriginClusterId((int) $options['origin_cluster_id']);
        }

        $this->publishWithLeaderRedirect($subject, $payload, $pubOpts);

        return $uuid->toString();
    }

    /**
     * Schedule a job natively using zromessage's Hierarchical Timing Wheel (`deliver_at_ms`).
     *
     * @param DateTimeInterface|DateInterval|int $delay
     */
    public function later($delay, $job, $data = '', $queue = null): string
    {
        return $this->enqueueUsing(
            $job,
            $this->createPayload($job, $this->getQueue($queue), $data),
            $queue,
            $delay,
            fn (string $payload, ?string $queue, $delay): string => $this->laterRaw($delay, $payload, $queue)
        );
    }

    /**
     * @param DateTimeInterface|DateInterval|int $delay
     */
    public function laterRaw($delay, string $payload, ?string $queue = null): string
    {
        $seconds = $this->secondsUntil($delay);

        return $this->pushRaw($payload, $queue, ['delay' => max(0, $seconds)]);
    }

    public function pop($queue = null): ?JobContract
    {
        $subject = $this->getQueue($queue);
        if (!isset($this->subscribedSubjects[$subject])) {
            $this->subscribedSubjects[$subject] = $this->client->subscribe($subject, $this->creditWindow);
        }

        $msg = $this->client->nextMessage($this->popTimeout);
        if ($msg === null) {
            return null;
        }

        return new ZroJob(
            container: $this->container,
            zro: $this,
            message: $msg,
            connectionName: $this->connectionName ?? 'zromessage',
            queue: $subject,
        );
    }

    /**
     * Acknowledge successful processing of a ZROv1 message.
     */
    public function ack(ZroMessage $message): void
    {
        $this->client->ack($message);
    }

    /**
     * Negatively acknowledge a message, optionally scheduling a delayed retry in the Timing Wheel.
     */
    public function nack(ZroMessage $message, int|float $delaySeconds = 0): void
    {
        $this->client->nack($message, $delaySeconds);
    }

    /**
     * Terminate a message and route it immediately to its Declarative DLQ (`dlq.<subject>`).
     */
    public function term(ZroMessage $message): void
    {
        $this->client->term($message);
    }

    /**
     * zromessage superpower: cancel a pending or scheduled Laravel job by its UUIDv7 before delivery.
     *
     * @return array{status: int, alreadyDelivered: int}
     */
    public function cancelJob(string $uuidV7, ?string $queue = null): array
    {
        return $this->client->cancel($this->getQueue($queue), UuidV7::fromString($uuidV7));
    }

    /**
     * zromessage superpower: mutate a pending/scheduled job's delay, payload, or priority by UUIDv7.
     *
     * @return array{status: int, alreadyDelivered: int}
     */
    public function updateJob(string $uuidV7, UpdateOptions $options, ?string $queue = null): array
    {
        return $this->client->update($this->getQueue($queue), UuidV7::fromString($uuidV7), $options);
    }

    /**
     * Publish a Broadcast (fan-out to all subscribers) message directly.
     */
    public function pushBroadcast(string $subject, string $payload, ?PublishOptions $opts = null): string
    {
        $opts = ($opts ?? PublishOptions::broadcast())->withTier($this->tier)->withCrc($this->crc);
        $uuid = $opts->msgUuid ?? UuidV7::now();
        $opts = $opts->withUuid($uuid);
        $this->publishWithLeaderRedirect($this->getQueue($subject), $payload, $opts);

        return $uuid->toString();
    }

    /**
     * Publish a MaxConsumers(N) message directly.
     */
    public function pushMaxConsumers(string $subject, string $payload, int $maxConsumers, ?PublishOptions $opts = null): string
    {
        $opts = ($opts ?? PublishOptions::maxConsumers($maxConsumers))->withTier($this->tier)->withCrc($this->crc);
        $uuid = $opts->msgUuid ?? UuidV7::now();
        $opts = $opts->withUuid($uuid);
        $this->publishWithLeaderRedirect($this->getQueue($subject), $payload, $opts);

        return $uuid->toString();
    }

    private function publishWithLeaderRedirect(string $subject, string $payload, PublishOptions $opts): void
    {
        for ($attempt = 0; $attempt < 3; $attempt++) {
            try {
                match ($opts->tier) {
                    DeliveryTier::Quorum => $this->client->publishQuorum($subject, $payload, $opts),
                    DeliveryTier::LocalWal => $this->client->publishDurable($subject, $payload, $opts),
                    default => $this->client->publish($subject, $payload, $opts),
                };

                return;
            } catch (NotLeaderException $e) {
                if ($e->leaderAddr === '' || $attempt === 2) {
                    throw $e;
                }
                // Redirect directly to the advertised Raft partition leader!
                $this->client->connect($e->leaderAddr);
            }
        }
    }
}
