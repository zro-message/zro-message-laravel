<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Protocol;

use ZroMessage\Laravel\Exceptions\ZroException;

/**
 * 48-byte cache-line-aligned ZROv1 wire frame header & codec.
 */
final class FrameHeader
{
    public const MAGIC = 'ZR';
    public const HEADER_LEN = 48;
    public const MAX_BODY_LEN = 65536;

    public const FLAG_HAS_EXT = 1 << 5;
    public const FLAG_CHUNKED = 1 << 6;
    public const FLAG_CRC_EN = 1 << 7;

    public const EXT_TAG_ORIGIN_CLUSTER = 0x07;

    public const UPDATE_DELIVER_AT = 1 << 0;
    public const UPDATE_PAYLOAD = 1 << 1;
    public const UPDATE_CATEGORY = 1 << 2;
    public const UPDATE_PRIORITY = 1 << 3;
    public const UPDATE_IF_UNDELIVERED_ONLY = 1 << 4;

    public function __construct(
        public readonly Opcode $opcode,
        public readonly int $flags = 0,
        public readonly int $subjectId = 0,
        public readonly ?UuidV7 $msgUuid = null,
        public readonly int $deliverAtMs = 0,
        public readonly int $maxConsumers = 0,
        public readonly int $bodyLen = 0,
        public readonly int $aux = 0,
        public readonly int $crc32c = 0,
    ) {
    }

    public static function makeFlags(DeliveryTier $tier, int $priority = 0, bool $crc = false, bool $hasExt = false): int
    {
        $p = max(0, min(7, $priority));
        $flags = ($tier->value & 0x03) | (($p & 0x07) << 2);
        if ($hasExt) {
            $flags |= self::FLAG_HAS_EXT;
        }
        if ($crc) {
            $flags |= self::FLAG_CRC_EN;
        }

        return $flags;
    }

    public function hasExt(): bool
    {
        return ($this->flags & self::FLAG_HAS_EXT) !== 0;
    }

    public function crcEnabled(): bool
    {
        return ($this->flags & self::FLAG_CRC_EN) !== 0;
    }

    /**
     * Compute hardware-accelerated Castagnoli CRC32C (unsigned 32-bit integer).
     */
    public static function computeCrc32c(string $data): int
    {
        // PHP's hash('crc32c', ..., true) returns 4-byte big-endian uint32.
        $raw = hash('crc32c', $data, true);
        $u = unpack('Nval', $raw);

        return (int) $u['val'];
    }

    /**
     * Encode an OriginClusterId extended header block (9 bytes: ext_len:2 + tag:1 + vlen:2 + u32:4).
     */
    public static function encodeOriginClusterExt(int $clusterId): string
    {
        return pack('vCvV', 7, self::EXT_TAG_ORIGIN_CLUSTER, 4, $clusterId);
    }

    /**
     * Parse optional OriginClusterId from raw TLV bytes (after 2-byte ext_len).
     */
    public static function parseOriginClusterFromExt(string $extRaw): ?int
    {
        $pos = 0;
        $len = strlen($extRaw);
        while ($pos < $len) {
            if ($pos + 3 > $len) {
                throw new ZroException('Malformed ZROv1 extended headers');
            }
            $tag = ord($extRaw[$pos]);
            $vlen = unpack('v', substr($extRaw, $pos + 1, 2))[1];
            $pos += 3;
            if ($pos + $vlen > $len) {
                throw new ZroException('Malformed ZROv1 extended header value');
            }
            $val = substr($extRaw, $pos, $vlen);
            $pos += $vlen;
            if ($tag === self::EXT_TAG_ORIGIN_CLUSTER) {
                if ($vlen !== 4) {
                    throw new ZroException('Invalid OriginClusterId TLV length');
                }

                return (int) unpack('V', $val)[1];
            }
        }

        return null;
    }

    /**
     * Encode a complete ZROv1 wire frame.
     */
    public function encode(string $payload = '', string $extBlock = ''): string
    {
        $flags = $this->flags;
        if ($extBlock !== '') {
            $flags |= self::FLAG_HAS_EXT;
        }
        $body = $extBlock . $payload;
        $bodyLen = strlen($body);
        if ($bodyLen > self::MAX_BODY_LEN) {
            throw new ZroException("Frame body ({$bodyLen} bytes) exceeds 64 KiB ZROv1 single-frame limit.");
        }

        $uuid = $this->msgUuid ?? UuidV7::nil();
        if ($this->opcode->requiresUuidV7() && !$uuid->isValidV7()) {
            throw new ZroException("Opcode {$this->opcode->name} requires a valid RFC 9562 UUIDv7.");
        }

        $prefix = self::MAGIC
            . chr($this->opcode->value & 0x3F)
            . chr($flags & 0xFF)
            . pack('V', $this->subjectId)
            . $uuid->bytes()
            . pack('PVVV', $this->deliverAtMs, $this->maxConsumers, $bodyLen, $this->aux);

        $crc = 0;
        if (($flags & self::FLAG_CRC_EN) !== 0) {
            $crc = self::computeCrc32c($prefix . $body);
        }

        return $prefix . pack('V', $crc) . $body;
    }

    /**
     * Decode a 48-byte ZROv1 header from raw bytes.
     */
    public static function decodeHeader(string $raw48): self
    {
        if (strlen($raw48) < self::HEADER_LEN) {
            throw new ZroException('Incomplete ZROv1 header.');
        }
        if (substr($raw48, 0, 2) !== self::MAGIC) {
            throw new ZroException('Invalid ZROv1 magic bytes.');
        }
        $verOp = ord($raw48[2]);
        if (($verOp >> 6) !== 0) {
            throw new ZroException('Unsupported ZROv1 protocol version.');
        }
        $opcode = Opcode::tryFrom($verOp & 0x3F);
        if ($opcode === null) {
            throw new ZroException(sprintf('Unknown ZROv1 opcode 0x%02x', $verOp & 0x3F));
        }

        $flags = ord($raw48[3]);
        $subjectId = (int) unpack('V', substr($raw48, 4, 4))[1];
        $uuid = UuidV7::fromBytes(substr($raw48, 8, 16));
        $tail = unpack('PdeliverAtMs/VmaxConsumers/VbodyLen/Vaux/Vcrc32c', substr($raw48, 24, 24));

        if ($tail['bodyLen'] > self::MAX_BODY_LEN) {
            throw new ZroException("Incoming frame body ({$tail['bodyLen']}) exceeds 64 KiB limit.");
        }

        return new self(
            opcode: $opcode,
            flags: $flags,
            subjectId: $subjectId,
            msgUuid: $uuid,
            deliverAtMs: (int) $tail['deliverAtMs'],
            maxConsumers: (int) $tail['maxConsumers'],
            bodyLen: (int) $tail['bodyLen'],
            aux: (int) $tail['aux'],
            crc32c: (int) $tail['crc32c'],
        );
    }
}
