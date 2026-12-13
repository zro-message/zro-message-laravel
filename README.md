# zro-message-laravel

Production-grade **Laravel Queue driver** & pure-PHP native `ZROv1` SDK for [**zromessage**](https://github.com/zro-message/zro-message) — designed for **zero-friction migration** from [`vyuldashev/laravel-queue-rabbitmq`](https://github.com/vyuldashev/laravel-queue-rabbitmq).

- **Zero PHP C-extensions required** (pure PHP 8.2+ sockets + built-in `hash('crc32c')`, no `ext-amqp` or `ext-sockets` needed).
- **Drop-in `vyuldashev/laravel-queue-rabbitmq` config compatibility**: reuses `hosts`, `queue`, `options.queue.exchange`, `options.ssl_options`, `after_commit`, and optional `ZRO_REPLACE_RABBITMQ_DRIVER=true` alias so existing `->onConnection('rabbitmq')` calls work without touching application code.
- **Native Scheduled Jobs**: `dispatch($job)->delay(now()->addMinutes(5))` uses zromessage's built-in Hierarchical Timing Wheel (`deliver_at_ms`) — no RabbitMQ delayed-exchange plugin or TTL dead-letter queue hacks required.
- **UUIDv7 Job Superpowers**: Cancel or reschedule/update any pending or delayed Laravel job by its `UUIDv7` before execution!
- **3-Tier Durability**: Switch between `wal` (`O_DIRECT` durable), `quorum` (3-node Multi-Raft `RF=3` with automatic `NotLeader` redirect), or `ephemeral` per connection.

---

## Installation

```bash
composer require zro-message/zro-message-laravel
```

Laravel auto-discovers `ZroQueueServiceProvider` and the `Zro` facade automatically.

Publish the optional config file:

```bash
php artisan vendor:publish --tag=zromessage-config
```

---

## Configuration (`config/queue.php`)

Add the `zromessage` connection to `config/queue.php`:

```php
'connections' => [
    // ...
    'zromessage' => [
        'driver' => 'zromessage',
        'hosts' => [
            [
                'host' => env('ZRO_HOST', '127.0.0.1'),
                'port' => (int) env('ZRO_PORT', 7222),
            ],
        ],
        'queue' => env('ZRO_QUEUE', 'default'),
        'exchange' => env('ZRO_EXCHANGE', ''),
        'auth_token' => env('ZRO_AUTH_TOKEN'),
        'tier' => env('ZRO_TIER', 'wal'), // 'wal' | 'quorum' | 'ephemeral'
        'crc' => true,
        'tls' => (bool) env('ZRO_TLS', false),
        'ssl_options' => [
            'cafile' => env('ZRO_SSL_CAFILE'),
            'local_cert' => env('ZRO_SSL_LOCALCERT'),
            'local_pk' => env('ZRO_SSL_LOCALKEY'),
            'verify_peer' => (bool) env('ZRO_SSL_VERIFY_PEER', true),
        ],
        'credit_window' => (int) env('ZRO_CREDIT_WINDOW', 1024),
        'pop_timeout' => (float) env('ZRO_POP_TIMEOUT', 0.1),
        'after_commit' => false,
    ],
],
```

Set in `.env`:

```dotenv
QUEUE_CONNECTION=zromessage
ZRO_HOST=127.0.0.1
ZRO_PORT=7222
```

Run standard Laravel workers (works with Supervisor & Horizon):

```bash
php artisan queue:work zromessage --tries=3 --backoff=5
```

---

## Drop-In Migration from `vyuldashev/laravel-queue-rabbitmq`

If your existing Laravel codebase already uses `vyuldashev/laravel-queue-rabbitmq` (with `QUEUE_CONNECTION=rabbitmq`, `->onConnection('rabbitmq')`, and RabbitMQ's `hosts` / `options.queue.exchange` / `options.ssl_options` config):

1. Install this package and remove `vyuldashev/laravel-queue-rabbitmq`:
   ```bash
   composer remove vyuldashev/laravel-queue-rabbitmq
   composer require zro-message/zro-message-laravel
   ```
2. Add one line to `.env`:
   ```dotenv
   ZRO_REPLACE_RABBITMQ_DRIVER=true
   RABBITMQ_HOST=127.0.0.1
   RABBITMQ_PORT=7222
   ```
3. Your existing `'rabbitmq'` block in `config/queue.php` (`hosts`, `queue`, `options.queue.exchange`, `options.ssl_options`, `after_commit`) is parsed natively by `ZroConnector` — **zero changes required** to your Jobs, Listeners, or `onConnection('rabbitmq')` calls!

### Concept Mapping

| `laravel-queue-rabbitmq` | `zromessage` (`zro-message-laravel`) |
| :--- | :--- |
| `exchange` + `queue` | Subject `"{exchange}.{queue}"` (or `"{queue}"` when exchange is empty) |
| `basic_ack` (`$job->delete()`) | `ZROv1` `Opcode::Ack` |
| `basic_nack` / delayed retry (`$job->release(30)`) | `ZROv1` `Opcode::Nack` with native Timing Wheel `deliver_at_ms` |
| `failed_jobs` + DLX (`$job->fail($e)`) | `ZROv1` `Opcode::Term` → Declarative DLQ `dlq.<subject>` + Laravel `failed_jobs` |
| Delayed message plugin (`->delay(...)`) | Native `ZROv1` `deliver_at_ms` (no plugin needed!) |
| Quorum queue (`x-queue-type: quorum`) | `'tier' => 'quorum'` (Fixed-K Multi-Raft `RF=3` with auto leader redirect) |

---

## zromessage Superpowers in Laravel

### Cancel or Reschedule a Pending/Delayed Job by `UUIDv7`

```php
use ZroMessage\Laravel\Client\UpdateOptions;
use ZroMessage\Laravel\Facades\Zro;

// Push a delayed job (returns its RFC 9562 UUIDv7)
$jobUuid = Queue::connection('zromessage')->later(now()->addMinutes(10), new SendInvoiceJob($id));

// Reschedule it to run immediately (or update its payload) before delivery
Zro::connection()->updateJob($jobUuid, UpdateOptions::create()->withImmediate());

// Or cancel it completely before any worker picks it up
$res = Zro::connection()->cancelJob($jobUuid);
// $res['status'] === 0 (Cancelled)
```

### Broadcast or `MaxConsumers(N)` Messaging

```php
use ZroMessage\Laravel\Facades\Zro;

// Fan-out to all subscribers
Zro::connection()->pushBroadcast('events.price.btcusd', json_encode(['price' => 98500]));

// Deliver to at most 3 unique consumers
Zro::connection()->pushMaxConsumers('alerts.critical', json_encode(['msg' => 'disk high']), 3);
```

---

## Testing

```bash
composer install
vendor/bin/phpunit
```

*(Live broker tests run automatically when `ZROD_BIN` or `../../target/release/zrod` is present, and skip cleanly otherwise.)*

## License

[Apache-2.0](LICENSE)
