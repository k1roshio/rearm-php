<?php

declare(strict_types=1);

namespace Rearm\Octane;

use Illuminate\Foundation\Application;
use Illuminate\Http\Request;
use Illuminate\Routing\Route;
use Laravel\Octane\ApplicationGateway;
use Laravel\Octane\Events\RequestTerminated;
use Rearm\Octane\Timing\LaravelExecutionTimer;
use Symfony\Component\HttpFoundation\Response;

/**
 * Same Octane terminate semantics with TIMING-only wall splits:
 * kernel terminate → RequestTerminated listeners → route controller flush.
 */
final class TimingApplicationGateway extends ApplicationGateway
{
    public function __construct(
        Application $app,
        Application $sandbox,
        private readonly LaravelExecutionTimer $timer,
    ) {
        parent::__construct($app, $sandbox);
    }

    public function terminate(Request $request, Response $response): void
    {
        $tKernel = hrtime(true);
        $this->sandbox->make(\Illuminate\Contracts\Http\Kernel::class)->terminate($request, $response);
        $this->timer->markTermKernelUs((int) ((hrtime(true) - $tKernel) / 1000));

        $tOctane = hrtime(true);
        $this->dispatchEvent($this->sandbox, new RequestTerminated($this->app, $this->sandbox, $request, $response));
        $this->timer->markTermOctaneUs((int) ((hrtime(true) - $tOctane) / 1000));

        $tFlush = hrtime(true);
        $route = $request->route();
        if ($route instanceof Route && method_exists($route, 'flushController')) {
            $route->flushController();
        }
        $this->timer->markTermRouteFlushUs((int) ((hrtime(true) - $tFlush) / 1000));
    }
}
