<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Queue;

use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Queue\Connectors\ConnectorInterface;
use ZroMessage\Laravel\Client\ZroClient;
use ZroMessage\Laravel\Protocol\DeliveryTier;

/**
 * Laravel Queue Connector for zromessage.
 *
 * Accepts both native `zromessage` configuration and `vyuldashev/laravel-queue-rabbitmq`
 * config shapes (`hosts`, `queue`, `options.queue.exchange`, `options.ssl_options`, `after_commit`)
 * for zero-friction migration.
 */
class ZroConnector implements ConnectorInterface
{
    /**
     * @param array<string, mixed> $config
     */
    public function connect(array $config): QueueContract
    {
        $hosts = $this->resolveHosts($config);
        $authToken = $this->resolveAuthToken($config);
        $sslOptions = $this->resolveSslOptions($config);
        $tls = (bool) ($config['tls'] ?? ($sslOptions !== []));
        $connectTimeout = (float) ($config['connect_timeout'] ?? $config['timeout'] ?? 5.0);
        $ioTimeout = (float) ($config['io_timeout'] ?? $config['timeout'] ?? 5.0);

        $client = new ZroClient(
            hosts: $hosts,
            authToken: $authToken,
            connectTimeout: $connectTimeout,
            ioTimeout: $ioTimeout,
            tls: $tls,
            sslOptions: $sslOptions,
        );

        $defaultQueue = (string) ($config['queue'] ?? 'default');
        $exchange = (string) ($config['exchange'] ?? ($config['options']['queue']['exchange'] ?? ''));
        $tier = $this->resolveTier((string) ($config['tier'] ?? 'wal'));
        $crc = (bool) ($config['crc'] ?? true);
        $creditWindow = (int) ($config['credit_window'] ?? 1024);
        $popTimeout = (float) ($config['pop_timeout'] ?? 0.1);
        $dispatchAfterCommit = (bool) ($config['after_commit'] ?? false);

        return new ZroQueue(
            client: $client,
            defaultQueue: $defaultQueue,
            exchange: $exchange,
            tier: $tier,
            crc: $crc,
            creditWindow: $creditWindow,
            popTimeout: $popTimeout,
            dispatchAfterCommit: $dispatchAfterCommit,
        );
    }

    /**
     * @param array<string, mixed> $config
     * @return list<string>
     */
    private function resolveHosts(array $config): array
    {
        $out = [];
        if (isset($config['hosts']) && is_array($config['hosts'])) {
            foreach ($config['hosts'] as $entry) {
                if (is_string($entry) && $entry !== '') {
                    $out[] = $entry;
                } elseif (is_array($entry)) {
                    $h = (string) ($entry['host'] ?? '127.0.0.1');
                    $p = (int) ($entry['port'] ?? 7222);
                    $out[] = "{$h}:{$p}";
                }
            }
        }

        if ($out === []) {
            $h = (string) ($config['host'] ?? '127.0.0.1');
            $p = (int) ($config['port'] ?? 7222);
            $out[] = "{$h}:{$p}";
        }

        return $out;
    }

    /**
     * @param array<string, mixed> $config
     */
    private function resolveAuthToken(array $config): ?string
    {
        if (isset($config['auth_token']) && is_string($config['auth_token']) && $config['auth_token'] !== '') {
            return $config['auth_token'];
        }
        // Fallback for migrated laravel-queue-rabbitmq configs that stored a token in `password`.
        if (isset($config['password']) && is_string($config['password']) && $config['password'] !== '' && $config['password'] !== 'guest') {
            return $config['password'];
        }

        return null;
    }

    /**
     * @param array<string, mixed> $config
     * @return array<string, mixed>
     */
    private function resolveSslOptions(array $config): array
    {
        $raw = $config['ssl_options'] ?? ($config['options']['ssl_options'] ?? []);
        if (!is_array($raw)) {
            return [];
        }

        return array_filter($raw, static fn ($v): bool => $v !== null && $v !== '');
    }

    private function resolveTier(string $tier): DeliveryTier
    {
        return match (strtolower(trim($tier))) {
            'ephemeral', 'tier0' => DeliveryTier::Ephemeral,
            'quorum', 'raft', 'tier2' => DeliveryTier::Quorum,
            'policy', 'default' => DeliveryTier::PolicyDefault,
            default => DeliveryTier::LocalWal,
        };
    }
}
