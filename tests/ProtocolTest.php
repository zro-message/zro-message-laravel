<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Tests;

use PHPUnit\Framework\TestCase;
use ZroMessage\Laravel\Protocol\DeliveryTier;
use ZroMessage\Laravel\Protocol\FrameHeader;
use ZroMessage\Laravel\Protocol\Opcode;
use ZroMessage\Laravel\Protocol\UuidV7;
use ZroMessage\Laravel\Queue\ZroConnector;

final class ProtocolTest extends TestCase
{
    public function testUuidV7IsValidMonotonicAndRoundtrips(): void
    {
        $a = UuidV7::now();
        $b = UuidV7::now();

        self::assertTrue($a->isValidV7());
        self::assertTrue($b->isValidV7());
        self::assertGreaterThan(0, $a->timestampMs());
        self::assertGreaterThan(0, strcmp($b->bytes(), $a->bytes()));

        $parsed = UuidV7::fromString($a->toString());
        self::assertSame($a->bytes(), $parsed->bytes());
    }

    public function testFrameHeaderEncodeDecodeWithCrcAndOriginClusterId(): void
    {
        $uuid = UuidV7::now();
        $ext = FrameHeader::encodeOriginClusterExt(7);
        $hdr = new FrameHeader(
            opcode: Opcode::Pub,
            flags: FrameHeader::makeFlags(DeliveryTier::LocalWal, 3, true, true),
            subjectId: 42,
            msgUuid: $uuid,
            deliverAtMs: 1700000000123,
            maxConsumers: 1,
        );

        $wire = $hdr->encode('hello-laravel', $ext);
        $decoded = FrameHeader::decodeHeader(substr($wire, 0, FrameHeader::HEADER_LEN));

        self::assertSame(Opcode::Pub, $decoded->opcode);
        self::assertSame(42, $decoded->subjectId);
        self::assertSame($uuid->bytes(), $decoded->msgUuid?->bytes());
        self::assertSame(1700000000123, $decoded->deliverAtMs);
        self::assertSame(1, $decoded->maxConsumers);
        self::assertTrue($decoded->crcEnabled());
        self::assertTrue($decoded->hasExt());

        $body = substr($wire, FrameHeader::HEADER_LEN);
        $expectedCrc = FrameHeader::computeCrc32c(substr($wire, 0, 44) . $body);
        self::assertSame($expectedCrc, $decoded->crc32c);

        $extLen = (int) unpack('v', substr($body, 0, 2))[1];
        $extRaw = substr($body, 2, $extLen);
        $payload = substr($body, 2 + $extLen);

        self::assertSame(7, FrameHeader::parseOriginClusterFromExt($extRaw));
        self::assertSame('hello-laravel', $payload);
    }

    public function testConnectorParsesRabbitMqStyleConfig(): void
    {
        $connector = new ZroConnector();
        $queue = $connector->connect([
            'driver' => 'rabbitmq',
            'hosts' => [
                ['host' => '127.0.0.1', 'port' => 7222, 'user' => 'guest', 'password' => 'guest'],
            ],
            'queue' => 'emails',
            'options' => [
                'queue' => [
                    'exchange' => 'app_events',
                ],
            ],
            'after_commit' => true,
        ]);

        self::assertSame('app_events.emails', $queue->getQueue(null));
        self::assertSame('app_events.orders.created', $queue->getQueue('orders/created'));
    }
}
