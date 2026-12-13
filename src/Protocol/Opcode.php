<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Protocol;

enum Opcode: int
{
    case Ping = 0x01;
    case Pong = 0x02;
    case RegSubject = 0x03;
    case RegSubjectAck = 0x04;
    case Pub = 0x05;
    case PubBatch = 0x06;
    case Sub = 0x07;
    case Unsub = 0x08;
    case Deliver = 0x09;
    case Ack = 0x0A;
    case Nack = 0x0B;
    case Term = 0x0C;
    case Credit = 0x0D;
    case Cancel = 0x0E;
    case CancelAck = 0x0F;
    case CancelNotify = 0x10;
    case Update = 0x11;
    case UpdateAck = 0x12;
    case PubAck = 0x13;
    case ClusterTopology = 0x14;
    case ClusterTopologyAck = 0x15;
    case NotLeader = 0x16;
    case Auth = 0x17;
    case AuthAck = 0x18;
    case Error = 0x3F;

    public function requiresUuidV7(): bool
    {
        return match ($this) {
            self::Pub,
            self::PubBatch,
            self::Deliver,
            self::Ack,
            self::Nack,
            self::Term,
            self::Cancel,
            self::CancelAck,
            self::CancelNotify,
            self::Update,
            self::UpdateAck,
            self::PubAck => true,
            default => false,
        };
    }
}
