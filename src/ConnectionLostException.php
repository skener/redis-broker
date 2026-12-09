<?php

declare(strict_types=1);

namespace RedisBroker;

/**
 * Redis unreachable (connect failure). The consumer's run() loop treats this
 * like a dropped connection: reset and retry. Other QueueExceptions (e.g. Lua
 * errors) stay fatal so real bugs surface instead of looping forever.
 */
final class ConnectionLostException extends QueueException
{
}
