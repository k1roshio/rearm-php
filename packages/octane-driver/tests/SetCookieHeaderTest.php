<?php

declare(strict_types=1);

namespace Rearm\Octane\Tests;

use PHPUnit\Framework\TestCase;
use Rearm\Octane\Worker;
use ReflectionMethod;
use Symfony\Component\HttpFoundation\Cookie;
use Symfony\Component\HttpFoundation\Response;

final class SetCookieHeaderTest extends TestCase
{
    public function test_multiple_set_cookies_are_lf_joined_not_comma_joined(): void
    {
        $response = new Response('ok', 200);
        $response->headers->setCookie(Cookie::create('XSRF-TOKEN', 'abc')->withExpires(1_766_000_000));
        $response->headers->setCookie(Cookie::create('laravel_session', 'xyz')->withHttpOnly());

        $worker = (new \ReflectionClass(Worker::class))->newInstanceWithoutConstructor();
        $method = new ReflectionMethod(Worker::class, 'packSymfonyResponse');
        $packed = $method->invoke($worker, $response);

        $this->assertArrayHasKey('Set-Cookie', $packed['headers']);
        $lines = explode("\n", $packed['headers']['Set-Cookie']);
        $this->assertCount(2, $lines);
        $this->assertStringContainsString('XSRF-TOKEN=abc', $lines[0]);
        $this->assertStringContainsString('laravel_session=xyz', $lines[1]);
        // Comma join would glue cookies after Expires= dates — must not happen.
        $this->assertStringNotContainsString("\n", $lines[0]);
        $this->assertDoesNotMatchRegularExpression('/XSRF-TOKEN=[^;]+, laravel_session=/', $packed['headers']['Set-Cookie']);
    }
}
