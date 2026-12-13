<?php

declare(strict_types=1);

namespace Rearm\Octane\Tests;

use PHPUnit\Framework\TestCase;
use Rearm\Octane\Timing\TerminableMiddleware;

final class TerminableMiddlewareTest extends TestCase
{
    protected function setUp(): void
    {
        TerminableMiddleware::clearCache();
    }

    public function test_class_without_terminate_is_false(): void
    {
        $this->assertFalse(TerminableMiddleware::classCapability(\stdClass::class));
        $this->assertFalse(TerminableMiddleware::classCapability(\stdClass::class));
    }

    public function test_unknown_alias_returns_null(): void
    {
        $this->assertNull(TerminableMiddleware::classCapability('middleware.alias.that.does.not.exist'));
    }

    public function test_remember_overrides_cache(): void
    {
        TerminableMiddleware::remember('Foo\\Bar', true);
        $this->assertTrue(TerminableMiddleware::classCapability('Foo\\Bar'));
        TerminableMiddleware::remember('Foo\\Bar', false);
        $this->assertFalse(TerminableMiddleware::classCapability('Foo\\Bar'));
    }
}
