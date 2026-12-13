<?php

declare(strict_types=1);

namespace Rearm\Octane\Listeners;

use Monolog\ResettableInterface;

/**
 * Octane-compatible Monolog reset (same channel walk as upstream).
 */
final class FlushMonologState
{
    public function handle(mixed $event): void
    {
        if (! $event->sandbox->resolved('log')) {
            return;
        }

        collect($event->sandbox->make('log')->getChannels())
            ->map->getLogger()
            ->filter(static function ($logger) {
                return $logger instanceof ResettableInterface;
            })->each->reset();
    }
}
