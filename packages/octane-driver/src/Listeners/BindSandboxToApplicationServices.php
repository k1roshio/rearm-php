<?php

declare(strict_types=1);

namespace Rearm\Octane\Listeners;

use Illuminate\Broadcasting\BroadcastManager;
use Illuminate\Contracts\Auth\Access\Gate;
use Illuminate\Contracts\Http\Kernel;
use Illuminate\Contracts\Pipeline\Hub;
use Illuminate\Notifications\ChannelManager;
use Illuminate\Routing\CompiledRouteCollection;
use Illuminate\Routing\RouteCollection;
use Illuminate\Session\DatabaseSessionHandler;

/**
 * Octane-equivalent of all GiveNewApplicationInstanceTo* listeners in one call.
 *
 * Same bind order and side effects as upstream; avoids per-listener dispatcher
 * and duplicate container lookups (e.g. DatabaseManager make-twice).
 */
final class BindSandboxToApplicationServices
{
    public function handle(mixed $event): void
    {
        $sandbox = $event->sandbox;

        if ($sandbox->resolved(Gate::class)) {
            $sandbox->make(Gate::class)->setContainer($sandbox);
        }

        if ($sandbox->resolved(BroadcastManager::class)) {
            $sandbox->make(BroadcastManager::class)->setApplication($sandbox);
        }

        if ($sandbox->resolved('db')) {
            $db = $sandbox->make('db');
            if (method_exists($db, 'setApplication')) {
                $db->setApplication($sandbox);
            }
        }

        if ($sandbox->resolved('session')) {
            $handler = $sandbox->make('session')->driver()->getHandler();
            if ($handler instanceof DatabaseSessionHandler && method_exists($handler, 'setContainer')) {
                $handler->setContainer($sandbox);
            }
        }

        if ($sandbox->resolved('filesystem')) {
            $sandbox->make('filesystem')->setApplication($sandbox);
        }

        $sandbox->make(Kernel::class)->setApplication($sandbox);

        if ($sandbox->resolved('log')) {
            $log = $sandbox->make('log');
            if (method_exists($log, 'setApplication')) {
                $log->setApplication($sandbox);
            }
        }

        if ($sandbox->resolved('mail.manager')) {
            $mail = $sandbox->make('mail.manager');
            $mail->setApplication($sandbox);
            $mail->forgetMailers();
        }

        if ($sandbox->resolved(ChannelManager::class)) {
            $channels = $sandbox->make(ChannelManager::class);
            $channels->setContainer($sandbox);
            $channels->forgetDrivers();
        }

        if ($sandbox->resolved(Hub::class)) {
            $sandbox->make(Hub::class)->setContainer($sandbox);
        }

        if ($sandbox->resolved('cache')) {
            $cache = $sandbox->make('cache');
            if (method_exists($cache, 'setApplication')) {
                $cache->setApplication($sandbox);
            }
        }

        // GiveNewApplicationInstanceToSessionManager is intentionally empty upstream.

        if ($sandbox->resolved('queue')) {
            $sandbox->make('queue')->setApplication($sandbox);
        }

        if ($sandbox->resolved('router')) {
            $sandbox->make('router')->setContainer($sandbox);

            if ($sandbox->resolved('routes')) {
                $routes = $sandbox->make('routes');

                if ($routes instanceof CompiledRouteCollection) {
                    $routes->setContainer($sandbox);
                    foreach ((function () {
                        return $this->nameCache ?? [];
                    })->call($routes) as $route) {
                        $route->setContainer($sandbox);
                    }
                } elseif ($routes instanceof RouteCollection) {
                    foreach ($routes as $route) {
                        $route->setContainer($sandbox);
                    }
                }
            }
        }

        if ($sandbox->resolved('validator')) {
            $sandbox->make('validator')->setContainer($sandbox);
        }

        if ($sandbox->resolved('view')) {
            $view = $sandbox->make('view');
            $view->setContainer($sandbox);
            $view->share('app', $sandbox);
        }
    }
}
