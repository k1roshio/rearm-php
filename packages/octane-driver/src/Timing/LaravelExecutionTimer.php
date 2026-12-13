<?php

declare(strict_types=1);

namespace Rearm\Octane\Timing;

use Illuminate\Foundation\Application;
use Illuminate\Routing\Events\PreparingResponse;
use Illuminate\Routing\Events\ResponsePrepared;
use Illuminate\Routing\Events\RouteMatched;
use Illuminate\Routing\Events\Routing;

/**
 * Observes Laravel HTTP stages via framework events + a once-prepended
 * kernel-entry mark middleware. Does not replace ApplicationGateway.
 *
 * Spans (µs): kernel, global_mw, route, route_mw, controller,
 * exception, resp_norm, terminate.
 *
 * When OctaneLifecycleProfiler is installed, `recv` is peeled out of the old
 * `kernel` bucket: kernel = after RequestReceived → first middleware mark.
 */
final class LaravelExecutionTimer
{
    private static bool $listenersRegistered = false;

    private static ?self $current = null;

    private int $tHandleStart = 0;

    /** Start/end of Octane RequestReceived dispatch. */
    private int $tBeforeRecv = 0;

    private int $tAfterRecv = 0;

    private int $tKernelEntryEnd = 0;

    private int $tRouting = 0;

    private int $tRouteMatched = 0;

    private int $tPreparing = 0;

    private int $tPrepared = 0;

    private int $tHandleEnd = 0;

    private int $exceptionUs = 0;

    private bool $sawPreparing = false;

    private int $kernelResolveUs = 0;

    private int $kernelHeadUs = 0;

    private int $kernelBindUs = 0;

    private int $kernelBootstrapUs = 0;

    private int $kernelPipelineSetupUs = 0;

    private int $termKernelUs = 0;

    private int $termOctaneUs = 0;

    private int $termRouteFlushUs = 0;

    private int $termEntryUs = 0;

    private int $termMwEnumUs = 0;

    private int $termMwResolveUs = 0;

    private int $termMwCallUs = 0;

    private int $termAppUs = 0;

    /**
     * Install process-wide listeners + prepend kernel-entry mark once.
     *
     * Laravel 11+ Http\Kernel has no getMiddleware(); read the property instead.
     * Without this mark, `kernel` incorrectly absorbed all global middleware.
     */
    public static function bootstrap(Application $app): void
    {
        self::ensureListeners($app);

        if (! $app->bound(\Illuminate\Contracts\Http\Kernel::class)) {
            return;
        }

        $kernel = $app->make(\Illuminate\Contracts\Http\Kernel::class);
        if (! method_exists($kernel, 'prependMiddleware')) {
            return;
        }

        $middleware = self::readGlobalMiddleware($kernel);
        if (! in_array(KernelEntryMarkMiddleware::class, $middleware, true)) {
            $kernel->prependMiddleware(KernelEntryMarkMiddleware::class);
        }
    }

    /**
     * @return list<string>
     */
    public static function readGlobalMiddleware(object $kernel): array
    {
        if (method_exists($kernel, 'getMiddleware')) {
            /** @var list<string> $mw */
            $mw = $kernel->getMiddleware();

            return $mw;
        }

        if (! property_exists($kernel, 'middleware')) {
            return [];
        }

        $ref = new \ReflectionProperty($kernel, 'middleware');

        /** @var list<string> $mw */
        $mw = $ref->getValue($kernel);

        return is_array($mw) ? array_values($mw) : [];
    }

    public static function begin(Application $sandbox): self
    {
        self::ensureListeners($sandbox);
        $timer = new self;
        self::$current = $timer;
        KernelEntryMarkMiddleware::setTimer($timer);
        $timer->tHandleStart = hrtime(true);

        return $timer;
    }

    public function markBeforeRequestReceived(): void
    {
        if ($this->tBeforeRecv === 0) {
            $this->tBeforeRecv = hrtime(true);
        }
    }

    public function markAfterRequestReceived(): void
    {
        if ($this->tAfterRecv === 0) {
            $this->tAfterRecv = hrtime(true);
        }
    }

    public function markKernelEntryEnd(): void
    {
        if ($this->tKernelEntryEnd === 0) {
            $this->tKernelEntryEnd = hrtime(true);
        }
    }

    public function markKernelResolveUs(int $us): void
    {
        $this->kernelResolveUs = $us;
    }

    public function markKernelHeadUs(int $us): void
    {
        $this->kernelHeadUs = $us;
    }

    public function markKernelBindUs(int $us): void
    {
        $this->kernelBindUs = $us;
    }

    public function markKernelBootstrapUs(int $us): void
    {
        $this->kernelBootstrapUs = $us;
    }

    public function markKernelPipelineSetupUs(int $us): void
    {
        $this->kernelPipelineSetupUs = $us;
    }

    public function markTermKernelUs(int $us): void
    {
        $this->termKernelUs = $us;
    }

    public function markTermOctaneUs(int $us): void
    {
        $this->termOctaneUs = $us;
    }

    public function markTermRouteFlushUs(int $us): void
    {
        $this->termRouteFlushUs = $us;
    }

    public function markTermEntryUs(int $us): void
    {
        $this->termEntryUs = $us;
    }

    public function markTermMwEnumUs(int $us): void
    {
        $this->termMwEnumUs = $us;
    }

    public function markTermMwResolveUs(int $us): void
    {
        $this->termMwResolveUs = $us;
    }

    public function markTermMwCallUs(int $us): void
    {
        $this->termMwCallUs = $us;
    }

    public function markTermAppUs(int $us): void
    {
        $this->termAppUs = $us;
    }

    public function markHandleEnd(): void
    {
        $this->tHandleEnd = hrtime(true);
    }

    public function markException(): void
    {
        if ($this->tHandleStart > 0) {
            $this->exceptionUs = (int) ((hrtime(true) - $this->tHandleStart) / 1000);
        }
    }

    /**
     * @return array<string, int>
     */
    public function finish(int $terminateUs): array
    {
        if ($this->tHandleEnd === 0) {
            $this->tHandleEnd = hrtime(true);
        }

        self::$current = null;
        KernelEntryMarkMiddleware::setTimer(null);

        return $this->computeSpansUs($terminateUs);
    }

    private static function ensureListeners(Application $sandbox): void
    {
        if (self::$listenersRegistered) {
            return;
        }

        $events = $sandbox->make('events');

        $events->listen(Routing::class, static function (): void {
            $t = self::$current;
            if ($t !== null && $t->tRouting === 0) {
                $t->tRouting = hrtime(true);
            }
        });

        $events->listen(RouteMatched::class, static function (RouteMatched $event): void {
            $t = self::$current;
            if ($t === null) {
                return;
            }
            if ($t->tRouteMatched === 0) {
                $t->tRouteMatched = hrtime(true);
            }

            // Do NOT mutate $event->route->middleware() here — routes are
            // process-long singletons; per-request appends accumulate and OOM/503.
            // For stacks without route middleware (bench API routes),
            // RouteMatched → PreparingResponse ≈ controller invocation.
            // When route middleware exists, it is included in `controller` until
            // a non-mutating probe is added.
            unset($event);
        });

        $events->listen(PreparingResponse::class, static function (): void {
            $t = self::$current;
            if ($t !== null && ! $t->sawPreparing) {
                $t->sawPreparing = true;
                $t->tPreparing = hrtime(true);
            }
        });

        $events->listen(ResponsePrepared::class, static function (): void {
            $t = self::$current;
            if ($t !== null) {
                $t->tPrepared = hrtime(true);
            }
        });

        self::$listenersRegistered = true;
    }

    /**
     * @return array<string, int>
     */
    private function computeSpansUs(int $terminateUs): array
    {
        $ns = static fn (int $a, int $b): int => $a > 0 && $b > 0 && $b >= $a
            ? (int) (($b - $a) / 1000)
            : 0;

        $kernelEnd = $this->tKernelEntryEnd > 0 ? $this->tKernelEntryEnd : $this->tRouting;
        $prep = $this->tPreparing > 0 ? $this->tPreparing : $this->tHandleEnd;
        $prepared = $this->tPrepared > 0 ? $this->tPrepared : $this->tHandleEnd;
        $beforeRecv = $this->tBeforeRecv > 0 ? $this->tBeforeRecv : $this->tHandleStart;
        $afterRecv = $this->tAfterRecv > 0 ? $this->tAfterRecv : $beforeRecv;

        // route_mw folded into controller unless a future non-mutating probe lands.
        $routeMw = 0;
        $controller = $ns($this->tRouteMatched, $prep);

        return [
            // Gateway work before RequestReceived (enableHttpMethodParameterOverride, …)
            'pre_recv' => $ns($this->tHandleStart, $beforeRecv),
            // HTTP kernel bind/bootstrap until first global middleware mark
            'kernel' => $ns($afterRecv, $kernelEnd),
            'global_mw' => $ns($kernelEnd, $this->tRouting),
            'route' => $ns($this->tRouting, $this->tRouteMatched),
            'route_mw' => $routeMw,
            'controller' => $controller,
            'resp_norm' => $ns($prep, $prepared),
            'exception' => $this->exceptionUs,
            // Wall time of gateway->terminate (kernel terminate + RequestTerminated)
            'terminate' => $terminateUs,
            // P1.1b kernel bind/bootstrap decomposition (named → ipc_timing.octane_listeners)
            'rr.k_resolve' => $this->kernelResolveUs,
            'rr.k_head' => $this->kernelHeadUs,
            'rr.k_bind' => $this->kernelBindUs,
            'rr.k_bootstrap' => $this->kernelBootstrapUs,
            'rr.k_pipe_setup' => $this->kernelPipelineSetupUs,
            // P1.1c termination decomposition
            'rr.t_kernel' => $this->termKernelUs,
            'rr.t_octane' => $this->termOctaneUs,
            'rr.t_route_flush' => $this->termRouteFlushUs,
            'rr.t_entry' => $this->termEntryUs,
            'rr.t_mw_enum' => $this->termMwEnumUs,
            'rr.t_mw_resolve' => $this->termMwResolveUs,
            'rr.t_mw_call' => $this->termMwCallUs,
            'rr.t_app' => $this->termAppUs,
        ];
    }
}
