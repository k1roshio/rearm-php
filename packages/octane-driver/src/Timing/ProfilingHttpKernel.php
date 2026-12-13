<?php

declare(strict_types=1);

namespace Rearm\Octane\Timing;

use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Contracts\Http\Kernel as KernelContract;
use Illuminate\Foundation\Events\Terminating;
use Illuminate\Foundation\Http\Events\RequestHandled;
use Illuminate\Http\Request;
use Illuminate\Routing\Pipeline;
use Illuminate\Support\Carbon;
use Illuminate\Support\Facades\Request as RequestFacade;
use ReflectionMethod;
use ReflectionProperty;
use Symfony\Component\HttpFoundation\Response;
use Throwable;

/**
 * HTTP kernel hot path with optional timing marks and safe head optimizations.
 *
 * When $timer is null (TIMING=0), behavior matches Foundation Kernel except:
 * Carbon::now() is skipped when no request-duration handlers are registered.
 */
final class ProfilingHttpKernel implements KernelContract
{
    public function __construct(
        private readonly KernelContract $inner,
        private readonly ?LaravelExecutionTimer $timer = null,
    ) {}

    public function handle($request)
    {
        $tHead = $this->timer !== null ? hrtime(true) : 0;
        $skipStartedAt = KernelHeadOptimizer::canSkipRequestStartedAt($this->inner);
        $startedAt = $skipStartedAt ? null : Carbon::now();
        $request->enableHttpMethodParameterOverride();
        if ($this->timer !== null) {
            $this->timer->markKernelHeadUs((int) ((hrtime(true) - $tHead) / 1000));
        }

        try {
            $response = $this->sendRequestThroughRouter($request);
        } catch (Throwable $e) {
            $this->timer?->markException();
            $handler = $this->app()->make(ExceptionHandler::class);
            $handler->report($e);
            $response = $handler->render($request, $e);
        }

        $this->app()['events']->dispatch(new RequestHandled($request, $response));

        if ($startedAt !== null && property_exists($this->inner, 'requestStartedAt')) {
            $ref = new ReflectionProperty($this->inner, 'requestStartedAt');
            $ref->setValue($this->inner, $startedAt);
        }

        return $response;
    }

    private function sendRequestThroughRouter(Request $request): Response
    {
        $app = $this->app();

        $tBind = $this->timer !== null ? hrtime(true) : 0;
        $app->instance('request', $request);
        RequestFacade::clearResolvedInstance();
        if ($this->timer !== null) {
            $this->timer->markKernelBindUs((int) ((hrtime(true) - $tBind) / 1000));
        }

        $tBoot = $this->timer !== null ? hrtime(true) : 0;
        $this->inner->bootstrap();
        if ($this->timer !== null) {
            $this->timer->markKernelBootstrapUs((int) ((hrtime(true) - $tBoot) / 1000));
        }

        $tPipe = $this->timer !== null ? hrtime(true) : 0;
        $middleware = $app->shouldSkipMiddleware() ? [] : $this->middleware();
        $pipeline = (new Pipeline($app))
            ->send($request)
            ->through($middleware);
        if ($this->timer !== null) {
            $this->timer->markKernelPipelineSetupUs((int) ((hrtime(true) - $tPipe) / 1000));
        }

        return $pipeline->then($this->dispatchToRouter());
    }

    public function terminate($request, $response)
    {
        if ($this->timer === null) {
            return $this->inner->terminate($request, $response);
        }

        $app = $this->app();

        $tEntry = hrtime(true);
        $app['events']->dispatch(new Terminating);
        $this->timer->markTermEntryUs((int) ((hrtime(true) - $tEntry) / 1000));

        $this->terminateMiddlewareInstrumented($request, $response);

        $tApp = hrtime(true);
        $app->terminate();
        $this->timer->markTermAppUs((int) ((hrtime(true) - $tApp) / 1000));

        if (! property_exists($this->inner, 'requestStartedAt')) {
            return;
        }

        $startedRef = new ReflectionProperty($this->inner, 'requestStartedAt');
        $startedAt = $startedRef->getValue($this->inner);
        if ($startedAt === null) {
            return;
        }

        $startedAt->setTimezone($app['config']->get('app.timezone') ?? 'UTC');

        $handlersRef = new ReflectionProperty($this->inner, 'requestLifecycleDurationHandlers');
        $handlers = $handlersRef->getValue($this->inner);
        $end = null;
        foreach ($handlers as ['threshold' => $threshold, 'handler' => $handler]) {
            $end ??= Carbon::now();
            if ($startedAt->diffInMilliseconds($end) > $threshold) {
                $handler($startedAt, $request, $response);
            }
        }

        $startedRef->setValue($this->inner, null);
    }

    private function terminateMiddlewareInstrumented(mixed $request, mixed $response): void
    {
        $app = $this->app();

        $tEnum = hrtime(true);
        $middlewares = $app->shouldSkipMiddleware() ? [] : array_merge(
            $this->gatherRouteMiddleware($request),
            LaravelExecutionTimer::readGlobalMiddleware($this->inner),
        );
        $this->timer?->markTermMwEnumUs((int) ((hrtime(true) - $tEnum) / 1000));

        $resolveUs = 0;
        $callUs = 0;

        $fastpath = $this->terminateFastpathEnabled();

        foreach ($middlewares as $middleware) {
            if (! is_string($middleware)) {
                continue;
            }

            [$name] = $this->parseMiddleware($middleware);

            if ($fastpath) {
                $capability = TerminableMiddleware::classCapability($name);
                if ($capability === false) {
                    continue;
                }
            }

            $tResolve = hrtime(true);
            $instance = $app->make($name);
            $resolveUs += (int) ((hrtime(true) - $tResolve) / 1000);

            $has = method_exists($instance, 'terminate');
            if ($fastpath) {
                TerminableMiddleware::remember($name, $has);
            }

            if (! $has) {
                continue;
            }

            $tCall = hrtime(true);
            $instance->terminate($request, $response);
            $callUs += (int) ((hrtime(true) - $tCall) / 1000);
        }

        $this->timer?->markTermMwResolveUs($resolveUs);
        $this->timer?->markTermMwCallUs($callUs);
    }

    /**
     * @return list<string>
     */
    private function gatherRouteMiddleware(mixed $request): array
    {
        $method = new ReflectionMethod($this->inner, 'gatherRouteMiddleware');

        /** @var list<string> $mw */
        $mw = $method->invoke($this->inner, $request);

        return is_array($mw) ? $mw : [];
    }

    /**
     * @return array{0: string, 1: mixed}
     */
    private function parseMiddleware(string $middleware): array
    {
        $method = new ReflectionMethod($this->inner, 'parseMiddleware');

        /** @var array{0: string, 1: mixed} $parsed */
        $parsed = $method->invoke($this->inner, $middleware);

        return $parsed;
    }

    /**
     * @return list<string>
     */
    private function middleware(): array
    {
        $mw = LaravelExecutionTimer::readGlobalMiddleware($this->inner);

        if ($this->timer === null) {
            return $mw;
        }

        $mw = array_values(array_filter(
            $mw,
            static fn ($m) => $m !== KernelEntryMarkMiddleware::class,
        ));
        array_unshift($mw, KernelEntryMarkMiddleware::class);

        return $mw;
    }

    private function dispatchToRouter(): \Closure
    {
        return function ($request) {
            $this->app()->instance('request', $request);

            $ref = new ReflectionProperty($this->inner, 'router');

            return $ref->getValue($this->inner)->dispatch($request);
        };
    }

    private function app(): Application
    {
        return $this->inner->getApplication();
    }

    /**
     * Skip container make() for middleware classes known to lack terminate().
     * Off by default for baseline profiling; enable via REARM_OCTANE_TERMINATE_FASTPATH=1.
     */
    private function terminateFastpathEnabled(): bool
    {
        $v = getenv('REARM_OCTANE_TERMINATE_FASTPATH');
        if (! is_string($v) || $v === '') {
            $cfg = $this->app()['config']->get('octane.rearm.terminate_fastpath', false);

            return filter_var($cfg, FILTER_VALIDATE_BOOLEAN);
        }

        return filter_var($v, FILTER_VALIDATE_BOOLEAN);
    }

    public function bootstrap()
    {
        return $this->inner->bootstrap();
    }

    public function getApplication()
    {
        return $this->inner->getApplication();
    }

    public function setApplication(Application $app)
    {
        return $this->inner->setApplication($app);
    }

    public function __call(string $name, array $arguments): mixed
    {
        return $this->inner->{$name}(...$arguments);
    }
}
