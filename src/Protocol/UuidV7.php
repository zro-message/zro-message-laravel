<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Protocol;

use InvalidArgumentException;

/**
 * RFC 9562 monotonic UUIDv7 generator and validator (16-byte big-endian).
 */
final class UuidV7
{
    public const NIL_BYTES = "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00";

    private static int $lastMs = 0;
    private static int $lastSeq = 0;

    private function __construct(private readonly string $bytes)
    {
        if (strlen($bytes) !== 16) {
            throw new InvalidArgumentException('UUIDv7 must be exactly 16 bytes.');
        }
    }

    public static function now(): self
    {
        $ms = (int) floor(microtime(true) * 1000.0);
        if ($ms <= self::$lastMs) {
            self::$lastSeq++;
            if (self::$lastSeq > 0x0FFF) {
                self::$lastMs++;
                self::$lastSeq = 0;
            }
            $ms = self::$lastMs;
        } else {
            self::$lastMs = $ms;
            self::$lastSeq = random_int(0, 0x03FF);
        }

        $rand = random_bytes(8);
        $b = pack(
            'nN',
            ($ms >> 32) & 0xFFFF,
            $ms & 0xFFFFFFFF
        );
        // Version 7 (0x7) + 12-bit monotonic sequence
        $b .= pack('n', 0x7000 | (self::$lastSeq & 0x0FFF));
        // Variant RFC 4122/9562 (0b10xxxxxx)
        $r0 = (ord($rand[0]) & 0x3F) | 0x80;
        $b .= chr($r0) . substr($rand, 1, 7);

        return new self($b);
    }

    public static function nil(): self
    {
        return new self(self::NIL_BYTES);
    }

    public static function fromBytes(string $bytes): self
    {
        if (strlen($bytes) !== 16) {
            throw new InvalidArgumentException('UUIDv7 raw bytes must be 16 bytes.');
        }

        return new self($bytes);
    }

    public static function fromString(string $uuid): self
    {
        if (!preg_match('/^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/', $uuid)) {
            throw new InvalidArgumentException("Invalid canonical UUID string: {$uuid}");
        }
        $bin = hex2bin(str_replace('-', '', $uuid));
        if ($bin === false || strlen($bin) !== 16) {
            throw new InvalidArgumentException("Failed to decode UUID string: {$uuid}");
        }
        $inst = new self($bin);
        if (!$inst->isValidV7()) {
            throw new InvalidArgumentException("UUID is not a valid RFC 9562 UUIDv7: {$uuid}");
        }

        return $inst;
    }

    public function isValidV7(): bool
    {
        $ver = (ord($this->bytes[6]) >> 4) & 0x0F;
        $var = (ord($this->bytes[8]) >> 6) & 0x03;

        return $ver === 7 && $var === 2;
    }

    public function bytes(): string
    {
        return $this->bytes;
    }

    public function timestampMs(): int
    {
        $parts = unpack('nhi/Nlo', substr($this->bytes, 0, 6));

        return (($parts['hi'] & 0xFFFF) << 32) | ($parts['lo'] & 0xFFFFFFFF);
    }

    public function toString(): string
    {
        $h = bin2hex($this->bytes);

        return sprintf(
            '%s-%s-%s-%s-%s',
            substr($h, 0, 8),
            substr($h, 8, 4),
            substr($h, 12, 4),
            substr($h, 16, 4),
            substr($h, 20, 12)
        );
    }

    public function __toString(): string
    {
        return $this->toString();
    }
}
