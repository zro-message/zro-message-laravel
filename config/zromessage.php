<?php

declare(strict_types=1);

return [
    /*
    |--------------------------------------------------------------------------
    | Default ZRO Queue Connection Name
    |--------------------------------------------------------------------------
    */
    'default_connection' => env('ZRO_QUEUE_CONNECTION', 'zromessage'),

    /*
    |--------------------------------------------------------------------------
    | Drop-In Migration for vyuldashev/laravel-queue-rabbitmq
    |--------------------------------------------------------------------------
    |
    | Set ZRO_REPLACE_RABBITMQ_DRIVER=true to register zromessage under the
    | `rabbitmq` queue driver alias as well. Existing code using
    | `QUEUE_CONNECTION=rabbitmq` or `->onConnection('rabbitmq')` will route
    | directly to zrod with zero application code changes.
    |
    */
    'replace_rabbitmq_driver' => (bool) env('ZRO_REPLACE_RABBITMQ_DRIVER', false),
];
