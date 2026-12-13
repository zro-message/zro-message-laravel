<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Facades;

use Illuminate\Support\Facades\Facade;
use ZroMessage\Laravel\Client\PublishOptions;
use ZroMessage\Laravel\Client\UpdateOptions;
use ZroMessage\Laravel\Client\ZroClient;
use ZroMessage\Laravel\Queue\ZroQueue;

/**
 * @method static ZroClient getClient()
 * @method static array{status: int, alreadyDelivered: int} cancelJob(string $uuidV7, ?string $queue = null)
 * @method static array{status: int, alreadyDelivered: int} updateJob(string $uuidV7, UpdateOptions $options, ?string $queue = null)
 * @method static string pushBroadcast(string $subject, string $payload, ?PublishOptions $opts = null)
 * @method static string pushMaxConsumers(string $subject, string $payload, int $maxConsumers, ?PublishOptions $opts = null)
 *
 * @see \ZroMessage\Laravel\Queue\ZroQueue
 */
class Zro extends Facade
{
    protected static function getFacadeAccessor(): string
    {
        return 'queue';
    }

    public static function connection(?string $name = null): ZroQueue
    {
        /** @var \Illuminate\Queue\QueueManager $mgr */
        $mgr = static::getFacadeRoot();
        $conn = $mgr->connection($name ?? config('zromessage.default_connection', 'zromessage'));
        if (!$conn instanceof ZroQueue) {
            throw new \RuntimeException('Selected Laravel queue connection is not backed by ZroQueue.');
        }

        return $conn;
    }
}
