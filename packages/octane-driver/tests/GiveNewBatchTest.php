<?php

declare(strict_types=1);

namespace Rearm\Octane\Tests;

use PHPUnit\Framework\TestCase;
use Rearm\Octane\Listeners\BindSandboxToApplicationServices;
use ReflectionMethod;

final class GiveNewBatchTest extends TestCase
{
    public function test_collapse_consecutive_duplicates(): void
    {
        $method = new ReflectionMethod(\Rearm\Octane\RearmServiceProvider::class, 'collapseConsecutiveDuplicates');
        $method->setAccessible(true);

        $in = ['A', 'B', 'B', 'B', 'C', 'B', 'D', 'D'];
        $out = $method->invoke(null, $in);

        $this->assertSame(['A', 'B', 'C', 'B', 'D'], $out);
    }

    public function test_bind_sandbox_listener_is_loadable(): void
    {
        $this->assertTrue(class_exists(BindSandboxToApplicationServices::class));
        $this->assertTrue(method_exists(BindSandboxToApplicationServices::class, 'handle'));
    }
}
