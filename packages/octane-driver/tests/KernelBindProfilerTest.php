<?php

declare(strict_types=1);

namespace Rearm\Octane\Tests;

use PHPUnit\Framework\TestCase;
use Rearm\Octane\Timing\KernelEntryMarkMiddleware;
use Rearm\Octane\Timing\LaravelExecutionTimer;

final class KernelBindProfilerTest extends TestCase
{
    public function test_read_global_middleware_via_property(): void
    {
        $kernel = new class
        {
            protected array $middleware = [
                'App\\Http\\Middleware\\A',
                'App\\Http\\Middleware\\B',
            ];
        };

        $this->assertSame(
            ['App\\Http\\Middleware\\A', 'App\\Http\\Middleware\\B'],
            LaravelExecutionTimer::readGlobalMiddleware($kernel),
        );
    }

    public function test_prepend_mark_not_duplicated_when_present(): void
    {
        $kernel = new class
        {
            public array $middleware = [KernelEntryMarkMiddleware::class, 'X'];

            public int $prependCalls = 0;

            public function prependMiddleware(string $middleware): void
            {
                $this->prependCalls++;
                array_unshift($this->middleware, $middleware);
            }
        };

        $middleware = LaravelExecutionTimer::readGlobalMiddleware($kernel);
        $this->assertContains(KernelEntryMarkMiddleware::class, $middleware);

        if (! in_array(KernelEntryMarkMiddleware::class, $middleware, true)) {
            $kernel->prependMiddleware(KernelEntryMarkMiddleware::class);
        }

        $this->assertSame(0, $kernel->prependCalls);
        $this->assertSame(KernelEntryMarkMiddleware::class, $kernel->middleware[0]);
    }
}
