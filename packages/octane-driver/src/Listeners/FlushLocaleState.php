<?php

declare(strict_types=1);

namespace Rearm\Octane\Listeners;

use Carbon\Laravel\ServiceProvider as CarbonServiceProvider;

/**
 * Same semantics as Octane's FlushLocaleState, with safe fast paths:
 * 1) do not resolve translator solely to reset it;
 * 2) skip Carbon provider churn when locale/fallback already match config.
 */
final class FlushLocaleState
{
    public function handle(mixed $event): void
    {
        $sandbox = $event->sandbox;

        // Level 1: never initialize translator just to flush it.
        if (! $sandbox->resolved('translator')) {
            return;
        }

        $config = $sandbox->make('config');
        $locale = $config->get('app.locale');
        $fallback = $config->get('app.fallback_locale');

        $translator = $sandbox->make('translator');
        $localeOk = $translator->getLocale() === $locale
            && $translator->getFallback() === $fallback;

        if (! $localeOk) {
            $translator->setLocale($locale);
            $translator->setFallback($fallback);
        }

        // Carbon locale follows app locale; skip provider churn when unchanged.
        if ($localeOk) {
            return;
        }

        $provider = tap(new CarbonServiceProvider($event->app))->updateLocale();

        collect($sandbox->getProviders($provider))
            ->values()
            ->whenNotEmpty(fn ($providers) => $providers->first()->setAppGetter(fn () => $sandbox));
    }
}
