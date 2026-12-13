<?php

declare(strict_types=1);

namespace ZroMessage\Laravel\Protocol;

enum DeliveryTier: int
{
    case PolicyDefault = 0;
    case Ephemeral = 1;
    case LocalWal = 2;
    case Quorum = 3;
}
