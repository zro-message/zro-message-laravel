<?php

declare(strict_types=1);

namespace ZroMessage\Laravel;

use Illuminate\Queue\QueueManager;
use Illuminate\Support\ServiceProvider;
use ZroMessage\Laravel\Queue\ZroConnector;

class ZroQueueServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__ . '/../config/zromessage.php', 'zromessage');

        $this->app->singleton('zromessage.connector', static fn (): ZroConnector => new ZroConnector());
    }

    public function boot(): void
    {
        if ($this->app->runningInConsole()) {
            $this->publishes([
                __DIR__ . '/../config/zromessage.php' => config_path('zromessage.php'),
            ], 'zromessage-config');
        }

        $this->app->afterResolving('queue', function (QueueManager $manager): void {
            $connector = fn (): ZroConnector => $this->app->make('zromessage.connector');

            $manager->addConnector('zromessage', $connector);

            // Optional zero-code-change migration mode for apps previously using
            // `vyuldashev/laravel-queue-rabbitmq` with `onConnection('rabbitmq')`.
            if ((bool) config('zromessage.replace_rabbitmq_driver', false)) {
                $manager->addConnector('rabbitmq', $connector);
            }
        });
    }
}
