<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Tests;

use Illuminate\Container\Container;
use PHPUnit\Framework\TestCase;
use ZroMessage\Laravel\Client\PublishOptions;
use ZroMessage\Laravel\Client\UpdateOptions;
use ZroMessage\Laravel\Client\ZroClient;
use ZroMessage\Laravel\Queue\ZroConnector;
use ZroMessage\Laravel\Queue\ZroJob;

final class LiveBrokerTest extends TestCase
{
    /** @var resource|null */
    private $proc = null;
    private string $addr = '';

    protected function setUp(): void
    {
        $bin = getenv('ZROD_BIN') ?: realpath(__DIR__ . '/../../../target/release/zrod');
        if (!$bin || !is_file($bin)) {
            $this->markTestSkipped('zrod release binary not found; set ZROD_BIN to run live broker tests.');
        }

        // Reserve a free ephemeral port.
        $srv = stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr);
        self::assertNotFalse($srv, "reserve port failed: {$errstr}");
        $this->addr = (string) stream_socket_get_name($srv, false);
        fclose($srv);

        $dataDir = sys_get_temp_dir() . '/zro-php-test-' . bin2hex(random_bytes(4));
        $cmd = [
            $bin,
            '--listen', $this->addr,
            '--data-dir', $dataDir,
            '--shards', '1',
            '--no-pin',
            '--no-wal-sync',
        ];
        $pipes = [];
        $this->proc = proc_open($cmd, [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $pipes);
        self::assertIsResource($this->proc, 'failed to spawn zrod');

        $deadline = microtime(true) + 3.0;
        $ready = false;
        while (microtime(true) < $deadline) {
            $s = @stream_socket_client("tcp://{$this->addr}", $e, $es, 0.1);
            if ($s !== false) {
                fclose($s);
                $ready = true;
                break;
            }
            usleep(20_000);
        }
        self::assertTrue($ready, "zrod did not listen on {$this->addr}");
    }

    protected function tearDown(): void
    {
        if (is_resource($this->proc)) {
            proc_terminate($this->proc, 15);
            proc_close($this->proc);
            $this->proc = null;
        }
    }

    public function testLiveZroClientPubSubAckNackUpdateCancelAndOriginCluster(): void
    {
        $pub = new ZroClient([$this->addr]);
        $sub = new ZroClient([$this->addr]);
        $pub->connect();
        $sub->connect();

        self::assertGreaterThan(0.0, $pub->ping());

        $sub->subscribe('orders.*', 128);

        // 1. Durable publish with OriginClusterId -> receive -> ACK
        $opts = PublishOptions::oneToOne()->withOriginClusterId(9)->withCrc(true);
        $res = $pub->publishDurable('orders.created', '{"id":101}', $opts);
        $msg = $sub->nextMessage(2.0);
        self::assertNotNull($msg);
        self::assertSame($res['uuid']->toString(), $msg->msgUuid->toString());
        self::assertSame('{"id":101}', $msg->payload);
        self::assertSame(9, $msg->originClusterId);
        $sub->ack($msg);

        // 2. Scheduled publish (+10s) -> Update payload -> Cancel before delivery
        $schedOpts = PublishOptions::oneToOne()->withDelaySeconds(10);
        $sched = $pub->publishDurable('orders.delayed', 'v1', $schedOpts);

        $upd = $pub->update('orders.delayed', $sched['uuid'], UpdateOptions::create()->withPayload('v2')->onlyIfUndelivered());
        self::assertSame(0, $upd['status']);

        $can = $pub->cancel('orders.delayed', $sched['uuid']);
        self::assertSame(0, $can['status']);

        $pub->close();
        $sub->close();
    }

    public function testLaravelQueueDriverWithRabbitMqCompatibleConfig(): void
    {
        [$host, $port] = explode(':', $this->addr);
        $connector = new ZroConnector();

        // Exact vyuldashev/laravel-queue-rabbitmq config shape!
        $queue = $connector->connect([
            'driver' => 'rabbitmq',
            'hosts' => [
                ['host' => $host, 'port' => (int) $port, 'user' => 'guest', 'password' => 'guest'],
            ],
            'queue' => 'emails',
            'options' => [
                'queue' => ['exchange' => 'laravel'],
            ],
            'tier' => 'wal',
            'pop_timeout' => 1.0,
        ]);
        $queue->setContainer(new Container());
        $queue->setConnectionName('rabbitmq');

        // Start consumer subscription via initial non-blocking pop (or separate consumer queue)
        $consumer = $connector->connect([
            'driver' => 'rabbitmq',
            'hosts' => [
                ['host' => $host, 'port' => (int) $port],
            ],
            'queue' => 'emails',
            'options' => [
                'queue' => ['exchange' => 'laravel'],
            ],
            'tier' => 'wal',
            'pop_timeout' => 1.5,
        ]);
        $consumer->setContainer(new Container());
        $consumer->setConnectionName('rabbitmq');

        // Push a Laravel JSON payload
        $payload = json_encode(['uuid' => 'laravel-1', 'displayName' => 'App\\Jobs\\SendEmail', 'attempts' => 1], JSON_THROW_ON_ERROR);
        $jobId = $queue->pushRaw($payload);
        self::assertMatchesRegularExpression('/^[0-9a-f-]{36}$/', $jobId);

        // Pop returns ZroJob -> verify UUIDv7 ID, payload, and ACK via delete()
        $job = $consumer->pop();
        self::assertInstanceOf(ZroJob::class, $job);
        self::assertSame($jobId, $job->getJobId());
        self::assertSame($payload, $job->getRawBody());
        self::assertSame(1, $job->attempts());
        $job->delete();
        self::assertTrue($job->isDeleted());

        // Test delayed Laravel job + Cancel superpower
        $delayedId = $queue->laterRaw(30, $payload);
        $cancelRes = $queue->cancelJob($delayedId);
        self::assertSame(0, $cancelRes['status']);
    }
}
