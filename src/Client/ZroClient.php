<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Client;

use ZroMessage\Laravel\Exceptions\BrokerException;
use ZroMessage\Laravel\Exceptions\NotLeaderException;
use ZroMessage\Laravel\Exceptions\ZroException;
use ZroMessage\Laravel\Protocol\DeliveryTier;
use ZroMessage\Laravel\Protocol\FrameHeader;
use ZroMessage\Laravel\Protocol\Opcode;
use ZroMessage\Laravel\Protocol\UuidV7;

/**
 * Pure-PHP ZROv1 binary wire client (zero C extensions required; supports TCP & TLS 1.3).
 */
class ZroClient
{
    /** @var resource|null */
    private $socket = null;

    private string $rxBuf = '';
    private int $nextSubId = 1;

    /** @var array<string, int> */
    private array $subjectCache = [];

    /** @var array<int, array{pattern: string, window: int, consumedMsgs: int, consumedBytes: int}> */
    private array $subs = [];

    /** @var list<ZroMessage> */
    private array $bufferedDeliveries = [];

    /**
     * @param list<string> $hosts One or more `host:port` endpoints (supports multi-node seed failover)
     * @param array<string, mixed> $sslOptions Optional PHP `ssl` stream context options for TLS 1.3
     */
    public function __construct(
        private array $hosts,
        private readonly ?string $authToken = null,
        private readonly float $connectTimeout = 5.0,
        private readonly float $ioTimeout = 5.0,
        private readonly bool $tls = false,
        private readonly array $sslOptions = [],
    ) {
        if ($this->hosts === []) {
            $this->hosts = ['127.0.0.1:7222'];
        }
    }

    public function connect(?string $preferredHost = null): void
    {
        $this->close();
        $candidates = $this->hosts;
        if ($preferredHost !== null && $preferredHost !== '') {
            array_unshift($candidates, $preferredHost);
            $candidates = array_values(array_unique($candidates));
        }

        $lastErr = 'no hosts configured';
        foreach ($candidates as $addr) {
            $scheme = $this->tls ? 'tls' : 'tcp';
            $uri = "{$scheme}://{$addr}";
            $ctx = $this->tls
                ? stream_context_create(['ssl' => array_merge(['verify_peer' => true, 'verify_peer_name' => true], $this->sslOptions)])
                : stream_context_create();

            $errno = 0;
            $errstr = '';
            $sock = @stream_socket_client($uri, $errno, $errstr, $this->connectTimeout, STREAM_CLIENT_CONNECT, $ctx);
            if ($sock === false) {
                $lastErr = "{$uri}: {$errstr} ({$errno})";
                continue;
            }

            stream_set_blocking($sock, true);
            $this->setSocketTimeout($sock, $this->ioTimeout);
            $this->socket = $sock;
            $this->rxBuf = '';
            $this->subjectCache = [];

            if ($this->authToken !== null && $this->authToken !== '') {
                $this->authenticate($this->authToken);
            }

            // Re-establish subscriptions if reconnecting.
            $prevSubs = $this->subs;
            $this->subs = [];
            foreach ($prevSubs as $spec) {
                $this->subscribe($spec['pattern'], $spec['window']);
            }

            return;
        }

        throw new ZroException("Failed to connect to zromessage broker: {$lastErr}");
    }

    public function isConnected(): bool
    {
        return is_resource($this->socket) && !feof($this->socket);
    }

    public function ensureConnected(): void
    {
        if (!$this->isConnected()) {
            $this->connect();
        }
    }

    public function close(): void
    {
        if (is_resource($this->socket)) {
            @fclose($this->socket);
        }
        $this->socket = null;
        $this->rxBuf = '';
        $this->bufferedDeliveries = [];
    }

    public function __destruct()
    {
        $this->close();
    }

    public function authenticate(string $token): void
    {
        $hdr = new FrameHeader(opcode: Opcode::Auth);
        $this->writeAll($hdr->encode($token));
        [$ack] = $this->readControlFrame(Opcode::AuthAck);
        if ($ack->aux !== 0) {
            throw new BrokerException($ack->aux, "zromessage authentication rejected (code {$ack->aux})");
        }
    }

    /**
     * Measure round-trip ping latency in milliseconds.
     */
    public function ping(): float
    {
        $this->ensureConnected();
        $t0 = hrtime(true);
        $this->writeAll((new FrameHeader(opcode: Opcode::Ping))->encode());
        $this->readControlFrame(Opcode::Pong);

        return (hrtime(true) - $t0) / 1_000_000.0;
    }

    public function registerSubject(string $subject): int
    {
        $this->ensureConnected();
        if (isset($this->subjectCache[$subject])) {
            return $this->subjectCache[$subject];
        }

        $hdr = new FrameHeader(opcode: Opcode::RegSubject);
        $this->writeAll($hdr->encode($subject));
        [$ack] = $this->readControlFrame(Opcode::RegSubjectAck);
        $this->subjectCache[$subject] = $ack->subjectId;

        return $ack->subjectId;
    }

    /**
     * Publish an ephemeral message (fire-and-forget; returns generated/supplied UUIDv7).
     */
    public function publish(string $subject, string $payload, ?PublishOptions $opts = null): UuidV7
    {
        $opts ??= PublishOptions::oneToOne()->withTier(DeliveryTier::Ephemeral);
        $sid = $this->registerSubject($subject);
        $uuid = $opts->msgUuid ?? UuidV7::now();

        $extBlock = $opts->originClusterId !== null
            ? FrameHeader::encodeOriginClusterExt($opts->originClusterId)
            : '';

        $hdr = new FrameHeader(
            opcode: Opcode::Pub,
            flags: FrameHeader::makeFlags($opts->tier, $opts->priority, $opts->crc, $extBlock !== ''),
            subjectId: $sid,
            msgUuid: $uuid,
            deliverAtMs: $opts->deliverAtMs,
            maxConsumers: $opts->maxConsumers,
        );
        $this->writeAll($hdr->encode($payload, $extBlock));

        return $uuid;
    }

    /**
     * Publish a Tier 1 (LocalWal) durable message and await broker PUB_ACK.
     *
     * @return array{uuid: UuidV7, seq: int}
     */
    public function publishDurable(string $subject, string $payload, ?PublishOptions $opts = null): array
    {
        $opts = ($opts ?? PublishOptions::oneToOne())->withTier(DeliveryTier::LocalWal);

        return $this->publishAcked($subject, $payload, $opts);
    }

    /**
     * Publish a Tier 2 (Quorum Multi-Raft RF=3) message and await majority PUB_ACK.
     *
     * @return array{uuid: UuidV7, seq: int}
     */
    public function publishQuorum(string $subject, string $payload, ?PublishOptions $opts = null): array
    {
        $opts = ($opts ?? PublishOptions::oneToOne())->withTier(DeliveryTier::Quorum);

        return $this->publishAcked($subject, $payload, $opts);
    }

    /**
     * @return array{uuid: UuidV7, seq: int}
     */
    private function publishAcked(string $subject, string $payload, PublishOptions $opts): array
    {
        $uuid = $this->publish($subject, $payload, $opts);
        [$ack] = $this->readControlFrame(Opcode::PubAck);
        if ($ack->msgUuid === null || $ack->msgUuid->bytes() !== $uuid->bytes()) {
            $this->close();
            throw new ZroException('PUB_ACK UUID correlation mismatch.');
        }

        return ['uuid' => $uuid, 'seq' => $ack->aux];
    }

    /**
     * Subscribe to a subject or wildcard pattern (`orders.*`, `orders.>`).
     */
    public function subscribe(string $pattern, int $creditWindow = 1024): int
    {
        $this->ensureConnected();
        $subId = $this->nextSubId++;
        $window = max(1, $creditWindow);

        $hdr = new FrameHeader(
            opcode: Opcode::Sub,
            maxConsumers: $window,
            aux: $subId,
        );
        $this->writeAll($hdr->encode($pattern));
        [$ack] = $this->readControlFrame(Opcode::Sub);
        if ($ack->aux !== $subId) {
            $this->close();
            throw new ZroException("SUB ACK mismatch: expected {$subId}, got {$ack->aux}");
        }

        $this->subs[$subId] = [
            'pattern' => $pattern,
            'window' => $window,
            'consumedMsgs' => 0,
            'consumedBytes' => 0,
        ];

        return $subId;
    }

    public function unsubscribe(int $subId): void
    {
        $this->ensureConnected();
        unset($this->subs[$subId]);
        $this->writeAll((new FrameHeader(opcode: Opcode::Unsub, aux: $subId))->encode());
    }

    /**
     * Receive the next delivered message, or null if timeout expires with no message.
     */
    public function nextMessage(float $timeoutSec = 1.0): ?ZroMessage
    {
        $this->ensureConnected();
        if ($this->bufferedDeliveries !== []) {
            return array_shift($this->bufferedDeliveries);
        }

        $deadline = microtime(true) + max(0.0, $timeoutSec);
        while (true) {
            $decoded = $this->tryDecodeFrame();
            if ($decoded !== null) {
                [$hdr, $extRaw, $payload] = $decoded;
                if ($hdr->opcode === Opcode::Deliver) {
                    $this->accountCredit($hdr->aux, strlen($payload));
                    $origin = $extRaw !== '' ? FrameHeader::parseOriginClusterFromExt($extRaw) : null;

                    return new ZroMessage(
                        msgUuid: $hdr->msgUuid ?? UuidV7::nil(),
                        subjectId: $hdr->subjectId,
                        subId: $hdr->aux,
                        maxConsumers: $hdr->maxConsumers,
                        deliverAtMs: $hdr->deliverAtMs,
                        payload: $payload,
                        originClusterId: $origin,
                    );
                }
                if ($hdr->opcode === Opcode::NotLeader) {
                    throw new NotLeaderException($hdr->aux, $payload);
                }
                if ($hdr->opcode === Opcode::Error) {
                    throw new BrokerException($hdr->aux);
                }
                // Ignore CancelNotify or stray async frames cleanly.
                continue;
            }

            $rem = $deadline - microtime(true);
            if ($rem <= 0.0) {
                return null;
            }
            if (!$this->readMore($rem)) {
                return null;
            }
        }
    }

    public function ack(ZroMessage $msg): void
    {
        $this->ensureConnected();
        $hdr = new FrameHeader(
            opcode: Opcode::Ack,
            subjectId: $msg->subjectId,
            msgUuid: $msg->msgUuid,
            aux: $msg->subId,
        );
        $this->writeAll($hdr->encode());
    }

    public function nack(ZroMessage $msg, int|float $retryDelaySeconds = 0): void
    {
        $this->ensureConnected();
        $deliverAtMs = $retryDelaySeconds > 0
            ? (int) floor((microtime(true) + $retryDelaySeconds) * 1000.0)
            : 0;
        $hdr = new FrameHeader(
            opcode: Opcode::Nack,
            subjectId: $msg->subjectId,
            msgUuid: $msg->msgUuid,
            deliverAtMs: $deliverAtMs,
            aux: $msg->subId,
        );
        $this->writeAll($hdr->encode());
    }

    public function term(ZroMessage $msg): void
    {
        $this->ensureConnected();
        $hdr = new FrameHeader(
            opcode: Opcode::Term,
            subjectId: $msg->subjectId,
            msgUuid: $msg->msgUuid,
            aux: $msg->subId,
        );
        $this->writeAll($hdr->encode());
    }

    /**
     * Cancel a pending or scheduled message by its UUIDv7.
     *
     * @return array{status: int, alreadyDelivered: int}
     */
    public function cancel(string $subject, UuidV7 $uuid): array
    {
        $sid = $this->registerSubject($subject);
        $hdr = new FrameHeader(
            opcode: Opcode::Cancel,
            subjectId: $sid,
            msgUuid: $uuid,
        );
        $this->writeAll($hdr->encode());
        [$ack] = $this->readControlFrame(Opcode::CancelAck);

        return [
            'status' => $ack->aux & 0xFF,
            'alreadyDelivered' => ($ack->aux >> 8) & 0xFFFFFF,
        ];
    }

    /**
     * Update an undelivered/scheduled message by its UUIDv7.
     *
     * @return array{status: int, alreadyDelivered: int}
     */
    public function update(string $subject, UuidV7 $uuid, UpdateOptions $opts): array
    {
        $mask = 0;
        if ($opts->deliverAtMs !== null) {
            $mask |= FrameHeader::UPDATE_DELIVER_AT;
        }
        if ($opts->payload !== null) {
            $mask |= FrameHeader::UPDATE_PAYLOAD;
        }
        if ($opts->maxConsumers !== null) {
            $mask |= FrameHeader::UPDATE_CATEGORY;
        }
        if ($opts->priority !== null) {
            $mask |= FrameHeader::UPDATE_PRIORITY;
        }
        if ($mask === 0) {
            throw new ZroException('UpdateOptions must mutate at least one field.');
        }
        if ($opts->ifUndeliveredOnly) {
            $mask |= FrameHeader::UPDATE_IF_UNDELIVERED_ONLY;
        }

        $sid = $this->registerSubject($subject);
        $hdr = new FrameHeader(
            opcode: Opcode::Update,
            flags: FrameHeader::makeFlags(DeliveryTier::PolicyDefault, $opts->priority ?? 0, $opts->crc),
            subjectId: $sid,
            msgUuid: $uuid,
            deliverAtMs: $opts->deliverAtMs ?? 0,
            maxConsumers: $opts->maxConsumers ?? 0,
            aux: $mask,
        );
        $this->writeAll($hdr->encode($opts->payload ?? ''));
        [$ack] = $this->readControlFrame(Opcode::UpdateAck);

        return [
            'status' => $ack->aux & 0xFF,
            'alreadyDelivered' => ($ack->aux >> 8) & 0xFFFFFF,
        ];
    }

    private function accountCredit(int $subId, int $payloadLen): void
    {
        if (!isset($this->subs[$subId])) {
            return;
        }
        $this->subs[$subId]['consumedMsgs']++;
        $this->subs[$subId]['consumedBytes'] += $payloadLen;
        $threshold = max(1, intdiv($this->subs[$subId]['window'], 2));
        if ($this->subs[$subId]['consumedMsgs'] >= $threshold) {
            $msgs = $this->subs[$subId]['consumedMsgs'];
            $bytes = max($this->subs[$subId]['consumedBytes'], $msgs * 65536);
            $this->subs[$subId]['consumedMsgs'] = 0;
            $this->subs[$subId]['consumedBytes'] = 0;
            $creditBody = pack('VP', $msgs, $bytes);
            $hdr = new FrameHeader(opcode: Opcode::Credit, aux: $subId);
            $this->writeAll($hdr->encode($creditBody));
        }
    }

    /**
     * @return array{0: FrameHeader, 1: string}
     */
    private function readControlFrame(Opcode $expected): array
    {
        $deadline = microtime(true) + $this->ioTimeout;
        while (true) {
            $decoded = $this->tryDecodeFrame();
            if ($decoded !== null) {
                [$hdr, $extRaw, $payload] = $decoded;
                if ($hdr->opcode === $expected) {
                    return [$hdr, $payload];
                }
                if ($hdr->opcode === Opcode::Deliver) {
                    $this->accountCredit($hdr->aux, strlen($payload));
                    $origin = $extRaw !== '' ? FrameHeader::parseOriginClusterFromExt($extRaw) : null;
                    $this->bufferedDeliveries[] = new ZroMessage(
                        msgUuid: $hdr->msgUuid ?? UuidV7::nil(),
                        subjectId: $hdr->subjectId,
                        subId: $hdr->aux,
                        maxConsumers: $hdr->maxConsumers,
                        deliverAtMs: $hdr->deliverAtMs,
                        payload: $payload,
                        originClusterId: $origin,
                    );
                    continue;
                }
                if ($hdr->opcode === Opcode::CancelNotify) {
                    continue;
                }
                if ($hdr->opcode === Opcode::NotLeader) {
                    throw new NotLeaderException($hdr->aux, $payload);
                }
                if ($hdr->opcode === Opcode::Error) {
                    throw new BrokerException($hdr->aux);
                }
                $this->close();
                throw new ZroException("Unexpected opcode {$hdr->opcode->name} (expected {$expected->name})");
            }

            $rem = $deadline - microtime(true);
            if ($rem <= 0.0 || !$this->readMore($rem)) {
                $this->close();
                throw new ZroException("Timed out waiting for {$expected->name} from zromessage.");
            }
        }
    }

    /**
     * @return array{0: FrameHeader, 1: string, 2: string}|null
     */
    private function tryDecodeFrame(): ?array
    {
        $bufLen = strlen($this->rxBuf);
        if ($bufLen < FrameHeader::HEADER_LEN) {
            return null;
        }
        $hdr = FrameHeader::decodeHeader(substr($this->rxBuf, 0, FrameHeader::HEADER_LEN));
        $total = FrameHeader::HEADER_LEN + $hdr->bodyLen;
        if ($bufLen < $total) {
            return null;
        }

        $rawFrame = substr($this->rxBuf, 0, $total);
        $this->rxBuf = $bufLen === $total ? '' : substr($this->rxBuf, $total);

        $body = substr($rawFrame, FrameHeader::HEADER_LEN);
        if ($hdr->crcEnabled()) {
            $computed = FrameHeader::computeCrc32c(substr($rawFrame, 0, 44) . $body);
            if ($computed !== $hdr->crc32c) {
                $this->close();
                throw new ZroException('CRC32C checksum mismatch on incoming ZROv1 frame.');
            }
        }

        $extRaw = '';
        $payload = $body;
        if ($hdr->hasExt()) {
            if (strlen($body) < 2) {
                throw new ZroException('Malformed extended headers in ZROv1 frame.');
            }
            $extLen = (int) unpack('v', substr($body, 0, 2))[1];
            if (strlen($body) < 2 + $extLen) {
                throw new ZroException('Truncated extended headers in ZROv1 frame.');
            }
            $extRaw = substr($body, 2, $extLen);
            $payload = substr($body, 2 + $extLen);
        }

        return [$hdr, $extRaw, $payload];
    }

    private function writeAll(string $data): void
    {
        if (!is_resource($this->socket)) {
            throw new ZroException('zromessage socket is not connected.');
        }
        $total = strlen($data);
        $written = 0;
        while ($written < $total) {
            $n = @fwrite($this->socket, substr($data, $written));
            if ($n === false || $n === 0) {
                $this->close();
                throw new ZroException('Failed to write frame to zromessage socket.');
            }
            $written += $n;
        }
    }

    private function readMore(float $timeoutSec): bool
    {
        if (!is_resource($this->socket)) {
            throw new ZroException('zromessage socket is not connected.');
        }
        $read = [$this->socket];
        $write = null;
        $except = null;
        $sec = (int) floor($timeoutSec);
        $usec = (int) (($timeoutSec - $sec) * 1_000_000);
        $ready = @stream_select($read, $write, $except, max(0, $sec), max(0, $usec));
        if ($ready === false || $ready === 0) {
            return false;
        }
        $chunk = @fread($this->socket, 65536);
        if ($chunk === false || $chunk === '') {
            if (feof($this->socket)) {
                $this->close();
                throw new ZroException('zromessage broker closed connection.');
            }

            return false;
        }
        $this->rxBuf .= $chunk;

        return true;
    }

    /**
     * @param resource $sock
     */
    private function setSocketTimeout($sock, float $seconds): void
    {
        $sec = (int) floor($seconds);
        $usec = (int) (($seconds - $sec) * 1_000_000);
        stream_set_timeout($sock, max(0, $sec), max(0, $usec));
    }
}
