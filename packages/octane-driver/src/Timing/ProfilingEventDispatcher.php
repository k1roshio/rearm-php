<?php

declare(strict_types=1);

namespace Rearm\Octane\Timing;

use Illuminate\Contracts\Events\Dispatcher as DispatcherContract;
use Laravel\Octane\Events\RequestHandled;
use Laravel\Octane\Events\RequestReceived;
use Laravel\Octane\Events\RequestTerminated;

/**
 * Decorator: times Octane request lifecycle listeners; proxies everything else.
 *
 * @mixin \Illuminate\Events\Dispatcher
 */
final class ProfilingEventDispatcher implements DispatcherContract
{
    public function __construct(
        private readonly object $inner,
        private readonly OctaneLifecycleProfiler $profiler,
    ) {}

    public function dispatch($event, $payload = [], $halt = false): array|null
    {
        if (is_object($event) && (
            $event instanceof RequestReceived
            || $event instanceof RequestTerminated
            || $event instanceof RequestHandled
        )) {
            return $this->dispatchProfiled($event, $halt);
        }

        return $this->inner->dispatch($event, $payload, $halt);
    }

    private function dispatchProfiled(object $event, bool $halt): array|null
    {
        if ($event instanceof RequestReceived) {
            $this->profiler->markRecvStart();
        }

        $eventName = $event::class;
        $payload = [$event];
        $listeners = $this->inner->getListeners($eventName);

        $responses = [];
        $bucket = [];

        $tAll = hrtime(true);
        foreach ($listeners as $listener) {
            $name = $this->profiler->nameForListener($listener);
            $t0 = hrtime(true);
            $response = $listener($eventName, $payload);
            $us = (int) ((hrtime(true) - $t0) / 1000);
            $bucket[$name] = ($bucket[$name] ?? 0) + $us;

            if ($halt && $response !== null) {
                $this->profiler->commitBucket($event, $bucket, (int) ((hrtime(true) - $tAll) / 1000));

                return $response;
            }
            if ($response === false) {
                break;
            }
            $responses[] = $response;
        }
        $this->profiler->commitBucket($event, $bucket, (int) ((hrtime(true) - $tAll) / 1000));

        return $halt ? null : $responses;
    }

    public function listen($events, $listener = null): void
    {
        $this->inner->listen($events, $listener);
    }

    public function subscribe($subscriber): void
    {
        $this->inner->subscribe($subscriber);
    }

    public function until($event, $payload = []): mixed
    {
        return $this->inner->until($event, $payload);
    }

    public function push($event, $payload = []): void
    {
        $this->inner->push($event, $payload);
    }

    public function flush($event): void
    {
        $this->inner->flush($event);
    }

    public function forget($event): void
    {
        $this->inner->forget($event);
    }

    public function forgetPushed(): void
    {
        $this->inner->forgetPushed();
    }

    public function hasListeners($eventName): bool
    {
        return $this->inner->hasListeners($eventName);
    }

    public function __call(string $method, array $parameters): mixed
    {
        return $this->inner->{$method}(...$parameters);
    }
}
