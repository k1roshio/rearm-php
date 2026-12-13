<?php

declare(strict_types=1);

namespace Rearm\Octane\Timing;

use Illuminate\Contracts\Http\Kernel as KernelContract;
use ReflectionProperty;

/**
 * Safe immutable-path helpers for HTTP kernel head work.
 *
 * Only skips Carbon::now() when the concrete kernel has no request-duration
 * handlers — request isolation and middleware behavior are unchanged.
 */
final class KernelHeadOptimizer
{
    /**
     * True when Kernel::terminate will not consult requestStartedAt for duration hooks.
     */
    public static function canSkipRequestStartedAt(KernelContract $kernel): bool
    {
        if (! property_exists($kernel, 'requestLifecycleDurationHandlers')) {
            return false;
        }

        $ref = new ReflectionProperty($kernel, 'requestLifecycleDurationHandlers');
        $handlers = $ref->getValue($kernel);

        return is_array($handlers) && $handlers === [];
    }
}
