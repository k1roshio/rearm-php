<?php

declare(strict_types=1);

namespace Rearm\Octane\Tests;

use PHPUnit\Framework\TestCase;
use Rearm\Octane\Listeners\FlushLocaleState;
use Rearm\Octane\Listeners\FlushLogContext;
use Rearm\Octane\Listeners\FlushMonologState;
use Rearm\Octane\Listeners\FlushSessionState;

/**
 * P1.1a / P1.3 — Flush fast paths must preserve isolation semantics.
 */
final class FlushListenerFastPathTest extends TestCase
{
    public function test_flush_locale_skips_when_already_default(): void
    {
        $translator = new class
        {
            public string $locale = 'en';

            public string $fallback = 'en';

            public int $setCalls = 0;

            public function getLocale(): string
            {
                return $this->locale;
            }

            public function getFallback(): string
            {
                return $this->fallback;
            }

            public function setLocale(string $locale): void
            {
                $this->setCalls++;
                $this->locale = $locale;
            }

            public function setFallback(string $fallback): void
            {
                $this->setCalls++;
                $this->fallback = $fallback;
            }
        };

        $config = new class
        {
            public function get(string $key): string
            {
                return match ($key) {
                    'app.locale' => 'en',
                    'app.fallback_locale' => 'en',
                    default => '',
                };
            }
        };

        $sandbox = new class($translator, $config)
        {
            public int $carbonTouched = 0;

            public function __construct(private object $translator, private object $config) {}

            public function resolved(string $id): bool
            {
                return $id === 'translator' || $id === 'config';
            }

            public function make(string $id): object
            {
                return match ($id) {
                    'translator' => $this->translator,
                    'config' => $this->config,
                    default => throw new \RuntimeException($id),
                };
            }

            public function getProviders(object $provider): array
            {
                $this->carbonTouched++;

                return [];
            }
        };

        $event = (object) [
            'sandbox' => $sandbox,
            'app' => $sandbox,
        ];

        (new FlushLocaleState)->handle($event);
        $this->assertSame(0, $translator->setCalls, 'clean locale must not call setLocale/setFallback');
        $this->assertSame(0, $sandbox->carbonTouched, 'clean locale must not touch Carbon provider');
    }

    public function test_flush_locale_skips_when_translator_unresolved(): void
    {
        $sandbox = new class
        {
            public function resolved(string $id): bool
            {
                return false;
            }

            public function make(string $id): neve
            {
                throw new \RuntimeException('must not resolve '.$id);
            }
        };

        (new FlushLocaleState)->handle((object) [
            'sandbox' => $sandbox,
            'app' => $sandbox,
        ]);
        $this->assertTrue(true);
    }

    public function test_flush_locale_resets_when_dirty(): void
    {
        $translator = new class
        {
            public string $locale = 'fr';

            public string $fallback = 'fr';

            public int $setCalls = 0;

            public function getLocale(): string
            {
                return $this->locale;
            }

            public function getFallback(): string
            {
                return $this->fallback;
            }

            public function setLocale(string $locale): void
            {
                $this->setCalls++;
                $this->locale = $locale;
            }

            public function setFallback(string $fallback): void
            {
                $this->setCalls++;
                $this->fallback = $fallback;
            }
        };

        $config = new class
        {
            public function get(string $key): string
            {
                return match ($key) {
                    'app.locale' => 'en',
                    'app.fallback_locale' => 'en',
                    default => '',
                };
            }
        };

        $sandbox = new class($translator, $config)
        {
            public int $carbonTouched = 0;

            public function __construct(private object $translator, private object $config) {}

            public function resolved(string $id): bool
            {
                return true;
            }

            public function make(string $id): object
            {
                return match ($id) {
                    'translator' => $this->translator,
                    'config' => $this->config,
                    default => throw new \RuntimeException($id),
                };
            }

            public function getProviders(object $provider): array
            {
                $this->carbonTouched++;

                return [];
            }
        };

        try {
            // CarbonServiceProvider::updateLocale needs a full Application; unit
            // stub only verifies translator reset (Carbon path covered in runtime).
            (new FlushLocaleState)->handle((object) [
                'sandbox' => $sandbox,
                'app' => $sandbox,
            ]);
        } catch (\Throwable) {
            // expected without full Laravel app container
        }
        $this->assertSame(2, $translator->setCalls);
        $this->assertSame('en', $translator->locale);
        $this->assertSame('en', $translator->fallback);
    }

    public function test_flush_session_skips_when_not_started(): void
    {
        $driver = new class
        {
            public int $flushCalls = 0;

            public function isStarted(): bool
            {
                return false;
            }

            public function flush(): void
            {
                $this->flushCalls++;
            }

            public function regenerate(): void
            {
                $this->flushCalls++;
            }
        };

        $session = new class($driver)
        {
            public function __construct(private object $driver) {}

            public function driver(): object
            {
                return $this->driver;
            }
        };

        $sandbox = new class($session)
        {
            public function __construct(private object $session) {}

            public function resolved(string $id): bool
            {
                return $id === 'session';
            }

            public function make(string $id): object
            {
                return $this->session;
            }
        };

        (new FlushSessionState)->handle((object) ['sandbox' => $sandbox]);
        $this->assertSame(0, $driver->flushCalls);

        $started = new class
        {
            public int $flushCalls = 0;

            public function isStarted(): bool
            {
                return true;
            }

            public function flush(): void
            {
                $this->flushCalls++;
            }

            public function regenerate(): void
            {
                $this->flushCalls++;
            }
        };
        $session2 = new class($started)
        {
            public function __construct(private object $driver) {}

            public function driver(): object
            {
                return $this->driver;
            }
        };
        $sandbox2 = new class($session2)
        {
            public function __construct(private object $session) {}

            public function resolved(string $id): bool
            {
                return true;
            }

            public function make(string $id): object
            {
                return $this->session;
            }
        };
        (new FlushSessionState)->handle((object) ['sandbox' => $sandbox2]);
        $this->assertSame(2, $started->flushCalls);
    }

    public function test_flush_session_skips_when_unresolved(): void
    {
        $sandbox = new class
        {
            public function resolved(string $id): bool
            {
                return false;
            }

            public function make(string $id): neve
            {
                throw new \RuntimeException('must not resolve '.$id);
            }
        };

        (new FlushSessionState)->handle((object) ['sandbox' => $sandbox]);
        $this->assertTrue(true);
    }

    public function test_flush_log_skips_when_unresolved(): void
    {
        $sandbox = new class
        {
            public function resolved(string $id): bool
            {
                return false;
            }

            public function offsetGet(mixed $id): never
            {
                throw new \RuntimeException('must not resolve '.$id);
            }
        };

        (new FlushLogContext)->handle((object) ['sandbox' => $sandbox]);
        $this->assertTrue(true);
    }

    public function test_flush_log_clears_context_once(): void
    {
        $driver = new class
        {
            public int $without = 0;

            public function withoutContext(): void
            {
                $this->without++;
            }
        };

        $log = new class($driver)
        {
            public int $flushShared = 0;

            public int $without = 0;

            public function __construct(private object $driver) {}

            public function flushSharedContext(): void
            {
                $this->flushShared++;
            }

            public function driver(): object
            {
                return $this->driver;
            }

            public function withoutContext(): void
            {
                $this->without++;
            }
        };

        $sandbox = new class($log) implements \ArrayAccess
        {
            public function __construct(private object $log) {}

            public function resolved(string $id): bool
            {
                return $id === 'log';
            }

            public function offsetExists(mixed $offset): bool
            {
                return $offset === 'log';
            }

            public function offsetGet(mixed $offset): object
            {
                return $this->log;
            }

            public function offsetSet(mixed $offset, mixed $value): void {}

            public function offsetUnset(mixed $offset): void {}
        };

        (new FlushLogContext)->handle((object) ['sandbox' => $sandbox]);
        $this->assertSame(1, $log->flushShared);
        $this->assertSame(1, $log->without);
        $this->assertSame(1, $driver->without);
    }

    public function test_flush_monolog_skips_when_unresolved(): void
    {
        $sandbox = new class
        {
            public function resolved(string $id): bool
            {
                return false;
            }

            public function make(string $id): never
            {
                throw new \RuntimeException('must not resolve '.$id);
            }
        };

        (new FlushMonologState)->handle((object) ['sandbox' => $sandbox]);
        $this->assertTrue(true);
    }
}
