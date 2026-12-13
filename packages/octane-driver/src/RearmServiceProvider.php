<?php

declare(strict_types=1);

namespace Rearm\Octane;

use Illuminate\Support\ServiceProvider;
use Laravel\Octane\Listeners\FlushLocaleState as OctaneFlushLocaleState;
use Laravel\Octane\Listeners\FlushLogContext as OctaneFlushLogContext;
use Laravel\Octane\Listeners\FlushMonologState as OctaneFlushMonologState;
use Laravel\Octane\Listeners\FlushSessionState as OctaneFlushSessionState;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToAuthorizationGate;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToBroadcastManager;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToCacheManager;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToDatabaseManager;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToDatabaseSessionHandler;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToFilesystemManager;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToHttpKernel;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToLogManager;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToMailManager;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToNotificationChannelManager;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToPipelineHub;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToQueueManager;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToRouter;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToSessionManager;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToValidationFactory;
use Laravel\Octane\Listeners\GiveNewApplicationInstanceToViewFactory;
use Rearm\Octane\Commands\InstallBinaryCommand;
use Rearm\Octane\Commands\RearmStartCommand;
use Rearm\Octane\Commands\StartCommand;
use Rearm\Octane\Commands\StartRearmCommand;
use Rearm\Octane\Listeners\BindSandboxToApplicationServices;
use Rearm\Octane\Listeners\FlushLocaleState;
use Rearm\Octane\Listeners\FlushLogContext;
use Rearm\Octane\Listeners\FlushMonologState;
use Rearm\Octane\Listeners\FlushSessionState;

class RearmServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/rearm.php', 'octane');

        $this->app->singleton(RearmServer::class, static fn () => new RearmServer);

        // Rewrite Octane listener class names before Octane registers them in boot().
        $this->app->booting(function () {
            $this->rewriteFlushListeners();
            $this->rewriteGiveNewListeners();
        });
    }

    public function boot(): void
    {
        $this->app->singleton(BindSandboxToApplicationServices::class);

        if ($this->app->runningInConsole()) {
            $this->publishes([
                __DIR__.'/../config/rearm.php' => config_path('octane-rearm.php'),
            ], 'rearm-config');

            $this->commands([
                StartRearmCommand::class,
                RearmStartCommand::class,
                InstallBinaryCommand::class,
            ]);

            // k1roshio/octane-driver-rearm is discovered before laravel/octane alphabetically,
            // so defer octane:start override until all providers have booted.
            $this->app->booted(function () {
                if ($this->app->runningInConsole()) {
                    $this->commands([StartCommand::class]);
                }
            });
        }
    }

    private function rewriteFlushListeners(): void
    {
        $enabled = $this->app['config']->get('octane.rearm.flush_fastpath', true);
        if (! filter_var($enabled, FILTER_VALIDATE_BOOLEAN)) {
            return;
        }

        $map = [
            OctaneFlushLocaleState::class => FlushLocaleState::class,
            OctaneFlushLogContext::class => FlushLogContext::class,
            OctaneFlushMonologState::class => FlushMonologState::class,
            OctaneFlushSessionState::class => FlushSessionState::class,
        ];

        $listeners = $this->app['config']->get('octane.listeners', []);
        if (! is_array($listeners) || $listeners === []) {
            return;
        }

        foreach ($listeners as $event => $list) {
            if (! is_array($list)) {
                continue;
            }
            $listeners[$event] = array_map(
                static fn ($listener) => is_string($listener) ? ($map[$listener] ?? $listener) : $listener,
                $list,
            );
        }

        $this->app['config']->set('octane.listeners', $listeners);
    }

    /**
     * Collapse GiveNewApplicationInstanceTo* into one batched listener (same order/semantics).
     */
    private function rewriteGiveNewListeners(): void
    {
        $env = getenv('REARM_OCTANE_GIVE_NEW_BATCH');
        if (is_string($env) && $env !== '') {
            $enabled = filter_var($env, FILTER_VALIDATE_BOOLEAN);
        } else {
            $enabled = filter_var(
                $this->app['config']->get('octane.rearm.give_new_batch', false),
                FILTER_VALIDATE_BOOLEAN,
            );
        }
        if (! $enabled) {
            return;
        }

        $map = [
            GiveNewApplicationInstanceToAuthorizationGate::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToBroadcastManager::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToDatabaseManager::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToDatabaseSessionHandler::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToFilesystemManager::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToHttpKernel::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToLogManager::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToMailManager::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToNotificationChannelManager::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToPipelineHub::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToCacheManager::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToSessionManager::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToQueueManager::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToRouter::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToValidationFactory::class => BindSandboxToApplicationServices::class,
            GiveNewApplicationInstanceToViewFactory::class => BindSandboxToApplicationServices::class,
        ];

        $listeners = $this->app['config']->get('octane.listeners', []);
        if (! is_array($listeners) || $listeners === []) {
            return;
        }

        foreach ($listeners as $event => $list) {
            if (! is_array($list)) {
                continue;
            }
            $mapped = array_map(
                static fn ($listener) => is_string($listener) ? ($map[$listener] ?? $listener) : $listener,
                $list,
            );
            $listeners[$event] = self::collapseConsecutiveDuplicates($mapped);
        }

        $this->app['config']->set('octane.listeners', $listeners);
    }

    /**
     * @param  list<mixed>  $listeners
     * @return list<mixed>
     */
    private static function collapseConsecutiveDuplicates(array $listeners): array
    {
        $out = [];
        $prev = null;
        foreach ($listeners as $listener) {
            if ($listener === $prev && is_string($listener)) {
                continue;
            }
            $out[] = $listener;
            $prev = $listener;
        }

        return $out;
    }
}
