<?php

declare(strict_types=1);

namespace Rearm\Octane\Timing;

/**
 * Process-local cache of whether a middleware class defines terminate().
 * Class capability is immutable — safe across requests on the same worker.
 */
final class TerminableMiddleware
{
    /** @var array<string, bool> */
    private static array $cache = [];

    /**
     * @return bool|null true/false when known from class_exists; null = must resolve via container
     */
    public static function classCapability(string $name): ?bool
    {
        if (isset(self::$cache[$name])) {
            return self::$cache[$name];
        }

        if (! class_exists($name)) {
            return null;
        }

        return self::$cache[$name] = method_exists($name, 'terminate');
    }

    public static function remember(string $name, bool $hasTerminate): void
    {
        self::$cache[$name] = $hasTerminate;
    }

    /** @internal testing */
    public static function clearCache(): void
    {
        self::$cache = [];
    }
}
