<?php

declare(strict_types=1);

namespace Rearm\Octane\Timing;

use Illuminate\Contracts\Foundation\Application;
use Illuminate\Contracts\Http\Kernel as KernelContract;
use ReflectionMethod;

/**
 * TIMING=0 production wrap: delegates handle() unchanged; terminates with
 * class-capability cache so non-terminable middleware are not container-made.
 *
 * Does not skip any middleware that defines terminate().
 */
final class TerminateOptimizingKernel implements KernelContract
{
    public function __construct(private readonly KernelContract $inner) {}

    public function handle($request)
    {
        return $this->inner->handle($request);
    }

    public function terminate($request, $response)
    {
        // Run Terminating + app->terminate + duration hooks via inner after we
        // replace terminateMiddleware behavior by doing the full terminate here
        // only for the middleware loop — simplest correct approach: call a
        // mirrored terminate that uses the fastpath resolver then delegates
        // the rest by invoking inner methods via reflection where needed.
        //
        // Prefer: temporarily impossible to override protected terminateMiddleware
        // on inner, so reimplement Foundation terminate body with fastpath.
        if (! method_exists($this->inner, 'terminate')) {
            return;
        }

        $app = $this->inner->getApplication();
        $app['events']->dispatch(new \Illuminate\Foundation\Events\Terminating);

        $this->terminateMiddleware($request, $response);

        $app->terminate();

        if (! property_exists($this->inner, 'requestStartedAt')) {
            return;
        }

        $startedRef = new \ReflectionProperty($this->inner, 'requestStartedAt');
        $startedAt = $startedRef->getValue($this->inner);
        if ($startedAt === null) {
            return;
        }

        $startedAt->setTimezone($app['config']->get('app.timezone') ?? 'UTC');
        $handlersRef = new \ReflectionProperty($this->inner, 'requestLifecycleDurationHandlers');
        $handlers = $handlersRef->getValue($this->inner);
        $end = null;
        foreach ($handlers as ['threshold' => $threshold, 'handler' => $handler]) {
            $end ??= \Illuminate\Support\Carbon::now();
            if ($startedAt->diffInMilliseconds($end) > $threshold) {
                $handler($startedAt, $request, $response);
            }
        }
        $startedRef->setValue($this->inner, null);
    }

    private function terminateMiddleware(mixed $request, mixed $response): void
    {
        $app = $this->inner->getApplication();
        $middlewares = $app->shouldSkipMiddleware() ? [] : array_merge(
            $this->gatherRouteMiddleware($request),
            LaravelExecutionTimer::readGlobalMiddleware($this->inner),
        );

        foreach ($middlewares as $middleware) {
            if (! is_string($middleware)) {
                continue;
            }

            [$name] = $this->parseMiddleware($middleware);

            $capability = TerminableMiddleware::classCapability($name);
            if ($capability === false) {
                continue;
            }

            $instance = $app->make($name);
            $has = method_exists($instance, 'terminate');
            TerminableMiddleware::remember($name, $has);
            if (! $has) {
                continue;
            }

            $instance->terminate($request, $response);
        }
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
