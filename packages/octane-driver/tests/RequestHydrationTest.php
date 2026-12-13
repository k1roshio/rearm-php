<?php

declare(strict_types=1);

namespace Rearm\Octane\Tests;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionMethod;
use Rearm\Octane\Worker;

/**
 * P1.2 / P1.3 — hydration must preserve HTTP semantics for both create modes.
 */
final class RequestHydrationTest extends TestCase
{
    private function create(Worker $worker, array $frame): \Illuminate\Http\Request
    {
        $method = new ReflectionMethod(Worker::class, 'createRequest');
        $method->setAccessible(true);

        return $method->invoke($worker, $frame);
    }

    private function worker(): Worker
    {
        return new Worker(sys_get_temp_dir(), sys_get_temp_dir().'/rearm-test.sock');
    }

    private function base(array $over = []): array
    {
        return array_merge([
            'method' => 'GET',
            'uri' => '/',
            'headers' => [],
            'remote_addr' => '127.0.0.1:1',
            'body' => '',
            'form' => null,
            'files' => null,
            'control' => null,
        ], $over);
    }

    private function setDirect(bool $direct): void
    {
        putenv('REARM_OCTANE_HYDRATE_DIRECT='.($direct ? '1' : '0'));
        $_ENV['REARM_OCTANE_HYDRATE_DIRECT'] = $direct ? '1' : '0';
        $_SERVER['REARM_OCTANE_HYDRATE_DIRECT'] = $direct ? '1' : '0';
    }

    public static function hydrateModes(): array
    {
        return [
            'create' => [false],
            'direct' => [true],
        ];
    }

    protected function setUp(): void
    {
        if (! class_exists(\Illuminate\Http\Request::class)) {
            $this->markTestSkipped('illuminate/http not installed in package test env');
        }
        $this->setDirect(false);
    }

    #[DataProvider('hydrateModes')]
    public function test_uri_query_headers_cookies_json_body_and_https(bool $direct): void
    {
        $this->setDirect($direct);
        $body = '{"hello":"world"}';
        $request = $this->create($this->worker(), $this->base([
            'method' => 'POST',
            'uri' => '/api/items?n=3&x=1',
            'headers' => [
                'content-type' => 'application/json',
                'accept' => 'application/json',
                'cookie' => 'a=1; b=two',
                'x-rearm-scheme' => 'https',
                'x-rearm-protocol' => 'HTTP/1.1',
                'host' => 'bench.local',
            ],
            'remote_addr' => '203.0.113.9:54321',
            'body' => $body,
        ]));

        $this->assertSame('POST', $request->getMethod());
        $this->assertSame('/api/items', $request->getPathInfo());
        $this->assertSame('3', $request->query('n'));
        $this->assertSame('1', $request->cookie('a'));
        $this->assertSame($body, $request->getContent());
        $this->assertTrue($request->isSecure());
        $this->assertNull($request->headers->get('x-rearm-scheme'));
    }

    #[DataProvider('hydrateModes')]
    public function test_form_urlencoded(bool $direct): void
    {
        $this->setDirect($direct);
        $request = $this->create($this->worker(), $this->base([
            'method' => 'POST',
            'uri' => '/form',
            'headers' => ['content-type' => 'application/x-www-form-urlencoded'],
            'form' => ['name' => 'rearm', 'ok' => '1'],
        ]));
        $this->assertSame('rearm', $request->input('name'));
        $this->assertSame('1', $request->input('ok'));
    }

    #[DataProvider('hydrateModes')]
    public function test_binary_body_preserved(bool $direct): void
    {
        $this->setDirect($direct);
        $bin = "\x00\x01\x02\xffbinary";
        $request = $this->create($this->worker(), $this->base([
            'method' => 'POST',
            'uri' => '/bin',
            'headers' => ['content-type' => 'application/octet-stream'],
            'body' => $bin,
        ]));
        $this->assertSame($bin, $request->getContent());
    }

    #[DataProvider('hydrateModes')]
    public function test_no_state_leak_across_successive_creates(bool $direct): void
    {
        $this->setDirect($direct);
        $worker = $this->worker();
        $a = $this->create($worker, $this->base([
            'uri' => '/a?x=1',
            'headers' => ['cookie' => 'sid=aaa', 'x-trace' => 'one'],
            'body' => 'first',
            'method' => 'POST',
        ]));
        $b = $this->create($worker, $this->base([
            'uri' => '/b',
            'headers' => [],
            'body' => '',
            'method' => 'GET',
        ]));

        $this->assertSame('aaa', $a->cookie('sid'));
        $this->assertNull($b->cookie('sid'));
        $this->assertSame('first', $a->getContent());
        $this->assertSame('', $b->getContent());
        $this->assertSame('/b', $b->getPathInfo());
        $this->assertNull($b->headers->get('x-trace'));
    }

    #[DataProvider('hydrateModes')]
    public function test_ipv6_remote_addr(bool $direct): void
    {
        $this->setDirect($direct);
        $request = $this->create($this->worker(), $this->base([
            'remote_addr' => '[2001:db8::1]:443',
        ]));
        $addr = (string) $request->server->get('REMOTE_ADDR');
        $this->assertTrue(str_contains($addr, '2001:db8::1') || $addr === '2001:db8::1');
    }
}
