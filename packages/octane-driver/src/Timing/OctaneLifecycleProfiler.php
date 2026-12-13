<?php

declare(strict_types=1);

namespace Rearm\Octane\Timing;

use Illuminate\Contracts\Events\Dispatcher as DispatcherContract;
use Illuminate\Foundation\Application;
use Laravel\Octane\Events\RequestHandled;
use Laravel\Octane\Events\RequestReceived;
use Laravel\Octane\Events\RequestTerminated;

/**
 * Profiles Octane RequestReceived / RequestTerminated listeners individually
 * without disabling any of them. Installs a dispatcher decorator on the sandbox.
 *
 * Enabled only for TIMING level 2 (caller gates install).
 */
final class OctaneLifecycleProfiler
{
    private ?object $innerDispatcher = null;

    private ?LaravelExecutionTimer $laravelTimer = null;

    /** @var array<string, int> */
    private array $recvListenersUs = [];

    /** @var array<string, int> */
    private array $termListenersUs = [];

    private int $recvTotalUs = 0;

    private int $termTotalUs = 0;

    private int $handledUs = 0;

    public function install(Application $sandbox, ?LaravelExecutionTimer $laravelTimer = null): void
    {
        $this->laravelTimer = $laravelTimer;
        $inner = $sandbox->make('events');
        $this->innerDispatcher = $inner;

        $decorator = new ProfilingEventDispatcher($inner, $this);
        $sandbox->instance('events', $decorator);
        $sandbox->instance(DispatcherContract::class, $decorator);
    }

    public function uninstall(Application $sandbox): void
    {
        if ($this->innerDispatcher === null) {
            return;
        }
        $sandbox->instance('events', $this->innerDispatcher);
        $sandbox->instance(DispatcherContract::class, $this->innerDispatcher);
        $this->innerDispatcher = null;
    }

    public function markRecvStart(): void
    {
        $this->laravelTimer?->markBeforeRequestReceived();
    }

    public function nameForListener(callable $listener): string
    {
        if (is_array($listener) && isset($listener[0])) {
            $class = is_object($listener[0]) ? $listener[0]::class : (string) $listener[0];

            return self::shortClass($class);
        }

        if ($listener instanceof \Closure) {
            $ref = new \ReflectionFunction($listener);
            $static = $ref->getStaticVariables();
            foreach (['listener', 'class', 'callback'] as $key) {
                if (! isset($static[$key])) {
                    continue;
                }
                $val = $static[$key];
                if (is_string($val)) {
                    return self::shortClass($val);
                }
                if (is_object($val)) {
                    return self::shortClass($val::class);
                }
                if (is_array($val) && isset($val[0])) {
                    $c = $val[0];

                    return self::shortClass(is_object($c) ? $c::class : (string) $c);
                }
            }

            return 'Closure';
        }

        if (is_string($listener)) {
            return self::shortClass($listener);
        }

        return 'callable';
    }

    /**
     * @param  array<string, int>  $bucket
     */
    public function commitBucket(object $event, array $bucket, int $wallUs): void
    {
        if ($event instanceof RequestReceived) {
            foreach ($bucket as $name => $us) {
                $this->recvListenersUs[$name] = ($this->recvListenersUs[$name] ?? 0) + $us;
            }
            $this->recvTotalUs = $wallUs;
            $this->laravelTimer?->markAfterRequestReceived();
        } elseif ($event instanceof RequestTerminated) {
            foreach ($bucket as $name => $us) {
                $this->termListenersUs[$name] = ($this->termListenersUs[$name] ?? 0) + $us;
            }
            $this->termTotalUs = $wallUs;
        } elseif ($event instanceof RequestHandled) {
            $this->handledUs = $wallUs;
        }
    }

    /**
     * @return array<string, int>
     */
    public function spansForHeader(): array
    {
        $out = [
            'recv' => $this->recvTotalUs,
            'term_evt' => $this->termTotalUs,
            'handled' => $this->handledUs,
        ];

        arsort($this->recvListenersUs);
        $i = 0;
        foreach ($this->recvListenersUs as $name => $us) {
            if ($us <= 0) {
                continue;
            }
            $out['rr.'.$name] = $us;
            if (++$i >= 48) {
                break;
            }
        }

        arsort($this->termListenersUs);
        $i = 0;
        foreach ($this->termListenersUs as $name => $us) {
            if ($us <= 0) {
                continue;
            }
            $out['rt.'.$name] = $us;
            if (++$i >= 16) {
                break;
            }
        }

        return $out;
    }

    private static function shortClass(string $class): string
    {
        $class = str_replace(['Laravel\\Octane\\Listeners\\', 'Rearm\\Octane\\Listeners\\'], '', $class);
        if (str_contains($class, '\\')) {
            $class = substr($class, strrpos($class, '\\') + 1);
        }

        return $class;
    }
}
