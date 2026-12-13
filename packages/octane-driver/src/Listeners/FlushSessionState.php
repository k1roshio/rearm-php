<?php

declare(strict_types=1);

namespace Rearm\Octane\Listeners;

/**
 * Same semantics as Octane's FlushSessionState, but skips flush/regenerate when
 * the session store was never started (warm binding alone must not force work).
 */
final class FlushSessionState
{
    public function handle(mixed $event): void
    {
        if (! $event->sandbox->resolved('session')) {
            return;
        }

        $driver = $event->sandbox->make('session')->driver();

        if (method_exists($driver, 'isStarted') && ! $driver->isStarted()) {
            return;
        }

        $driver->flush();
        $driver->regenerate();
    }
}
