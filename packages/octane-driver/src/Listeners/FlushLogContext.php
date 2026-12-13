<?php

declare(strict_types=1);

namespace Rearm\Octane\Listeners;

/**
 * Octane-compatible log context flush; resolves the log driver at most once.
 */
final class FlushLogContext
{
    public function handle(mixed $event): void
    {
        if (! $event->sandbox->resolved('log')) {
            return;
        }

        $log = $event->sandbox['log'];

        if (method_exists($log, 'flushSharedContext')) {
            $log->flushSharedContext();
        }

        $driver = method_exists($log, 'driver') ? $log->driver() : null;

        if (is_object($driver) && method_exists($driver, 'withoutContext')) {
            $driver->withoutContext();
        }

        if (method_exists($log, 'withoutContext')) {
            $log->withoutContext();
        }
    }
}
