<?php

declare(strict_types=1);

namespace Rearm\Octane\Tests;

use PHPUnit\Framework\TestCase;
use Rearm\Octane\BinaryInstaller;
use RuntimeException;

final class BinaryInstallerTest extends TestCase
{
    public function test_detect_target_on_linux(): void
    {
        if (PHP_OS_FAMILY !== 'Linux') {
            $this->markTestSkipped('Linux only');
        }

        $target = (new BinaryInstaller)->detectTarget();
        $this->assertContains($target, [
            'x86_64-unknown-linux-gnu',
            'aarch64-unknown-linux-gnu',
        ]);
    }

    public function test_default_destination_ends_with_bin_rearm_server(): void
    {
        $path = BinaryInstaller::defaultDestination('/tmp/app');
        $this->assertSame('/tmp/app'.DIRECTORY_SEPARATOR.'bin'.DIRECTORY_SEPARATOR.'rearm-server', $path);
    }

    public function test_detect_target_rejects_non_linux(): void
    {
        if (PHP_OS_FAMILY === 'Linux') {
            $this->markTestSkipped('Need non-Linux host to assert rejection');
        }

        $this->expectException(RuntimeException::class);
        (new BinaryInstaller)->detectTarget();
    }

    public function test_parse_checksums_file_finds_asset(): void
    {
        $installer = new BinaryInstaller;
        $text = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  rearm-server-x86_64-unknown-linux-gnu.tar.gz\n";
        $hash = $installer->parseChecksumsFile($text, 'rearm-server-x86_64-unknown-linux-gnu.tar.gz');
        $this->assertSame(str_repeat('a', 64), $hash);
    }

    public function test_assert_file_sha256_rejects_mismatch(): void
    {
        $installer = new BinaryInstaller;
        $path = tempnam(sys_get_temp_dir(), 'rearm-hash-');
        $this->assertNotFalse($path);
        file_put_contents($path, 'hello');

        try {
            $this->expectException(RuntimeException::class);
            $installer->assertFileSha256($path, str_repeat('0', 64));
        } finally {
            @unlink($path);
        }
    }

    public function test_assert_file_sha256_accepts_match(): void
    {
        $installer = new BinaryInstaller;
        $path = tempnam(sys_get_temp_dir(), 'rearm-hash-');
        $this->assertNotFalse($path);
        file_put_contents($path, 'hello');
        $expected = hash_file('sha256', $path);
        $this->assertNotFalse($expected);

        try {
            $installer->assertFileSha256($path, $expected);
            $this->assertTrue(true);
        } finally {
            @unlink($path);
        }
    }
}
