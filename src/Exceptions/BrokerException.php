<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Exceptions;

class BrokerException extends ZroException
{
    public function __construct(public readonly int $statusCode, string $message = '')
    {
        parent::__construct($message !== '' ? $message : "zromessage broker returned error code {$statusCode}", $statusCode);
    }
}
