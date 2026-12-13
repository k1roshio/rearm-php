<?php

declare(strict_types=1);

namespace Rearm\Octane\Timing;

use Closure;
use Illuminate\Http\Request;

/**
 * First global middleware when timing is on: marks end of kernel entry
 * (request bind + bootstrap + pipeline setup) before other global middleware.
 */
final class KernelEntryMarkMiddleware
{
    private static ?LaravelExecutionTimer $timer = null;

    public static function setTimer(?LaravelExecutionTimer $timer): void
    {
        self::$timer = $timer;
    }

    public function handle(Request $request, Closure $next): mixed
    {
        self::$timer?->markKernelEntryEnd();

        return $next($request);
    }
}
