<?php

declare(strict_types=1);

namespace Rearm\Octane;

use MessagePack\Packer;
use MessagePack\Type\Bin;
use MessagePack\Type\Map;
use MessagePack\BufferUnpacker;
use RuntimeException;

/**
 * Length-prefixed MessagePack codec matching crates/rearm-protocol.
 *
 * Wire layout: [u32 BE length][msgpack body]
 *
 * Prefers the C `msgpack` extension when loaded; falls back to rybakit/msgpack.
 */
final class Protocol
{
    public const MAX_FRAME_SIZE = 64 * 1024 * 1024;

    private ?Packer $packer = null;

    private readonly bool $useExt;

    public function __construct(?Packer $packer = null)
    {
        $this->useExt = $packer === null && extension_loaded('msgpack') && function_exists('msgpack_pack');
        if (! $this->useExt) {
            $this->packer = $packer ?? new Packer;
        }
    }

    /**
     * @param  array{
     *     method?: string,
     *     uri?: string,
     *     headers?: array<string, string>,
     *     remote_addr?: string,
     *     body?: string,
     *     form?: array<string, string>|null,
     *     files?: list<array{field: string, path: string, original_name: string, mime: string, size: int|string}>|null,
     *     control?: string|null
     * }  $request
     */
    public function encodeRequest(array $request): string
    {
        $map = [
            'method' => (string) ($request['method'] ?? ''),
            'uri' => (string) ($request['uri'] ?? ''),
            'headers' => $this->stringMap($request['headers'] ?? []),
            'remote_addr' => (string) ($request['remote_addr'] ?? ''),
            'body' => (string) ($request['body'] ?? ''),
        ];

        if (array_key_exists('form', $request) && $request['form'] !== null) {
            $map['form'] = $this->stringMap($request['form']);
        }

        if (array_key_exists('files', $request) && $request['files'] !== null) {
            $files = [];
            foreach ($request['files'] as $file) {
                $files[] = [
                    'field' => (string) ($file['field'] ?? ''),
                    'path' => (string) ($file['path'] ?? ''),
                    'original_name' => (string) ($file['original_name'] ?? ''),
                    'mime' => (string) ($file['mime'] ?? ''),
                    'size' => (int) ($file['size'] ?? 0),
                ];
            }
            $map['files'] = $files;
        }

        if (array_key_exists('control', $request) && $request['control'] !== null) {
            $map['control'] = (string) $request['control'];
        }

        return $this->frame($map);
    }

    /**
     * @param  array{status: int, headers?: array<string, string>, body?: string}  $response
     */
    public function encodeResponse(array $response): string
    {
        return $this->frame([
            'status' => (int) ($response['status'] ?? 200),
            'headers' => $this->stringMap($response['headers'] ?? []),
            'body' => (string) ($response['body'] ?? ''),
        ]);
    }

    /**
     * Decode a MessagePack payload (without the 4-byte length prefix).
     *
     * @return array<string, mixed>
     */
    public function decode(string $payload): array
    {
        if ($this->useExt) {
            $value = msgpack_unpack($payload);
        } else {
            $unpacker = new BufferUnpacker;
            $unpacker->reset($payload);
            $value = $unpacker->unpack();
        }

        if (! is_array($value)) {
            throw new RuntimeException('Protocol frame must decode to a map.');
        }

        return $value;
    }

    /**
     * @return array{
     *     method: string,
     *     uri: string,
     *     headers: array<string, string>,
     *     remote_addr: string,
     *     body: string,
     *     form: array<string, string>|null,
     *     files: list<array{field: string, path: string, original_name: string, mime: string, size: int}>|null,
     *     control: string|null
     * }
     */
    public function decodeRequest(string $payload): array
    {
        $raw = $this->decode($payload);

        $files = null;
        if (isset($raw['files']) && is_array($raw['files'])) {
            $files = [];
            foreach ($raw['files'] as $file) {
                if (! is_array($file)) {
                    continue;
                }
                $files[] = [
                    'field' => (string) ($file['field'] ?? ''),
                    'path' => (string) ($file['path'] ?? ''),
                    'original_name' => (string) ($file['original_name'] ?? ''),
                    'mime' => (string) ($file['mime'] ?? ''),
                    'size' => (int) ($file['size'] ?? 0),
                ];
            }
        }

        $form = null;
        if (isset($raw['form']) && is_array($raw['form'])) {
            $form = $this->stringMap($raw['form']);
        }

        return [
            'method' => (string) ($raw['method'] ?? ''),
            'uri' => (string) ($raw['uri'] ?? ''),
            'headers' => $this->stringMap(is_array($raw['headers'] ?? null) ? $raw['headers'] : []),
            'remote_addr' => (string) ($raw['remote_addr'] ?? ''),
            'body' => $this->asBytes($raw['body'] ?? ''),
            'form' => $form,
            'files' => $files,
            'control' => isset($raw['control']) ? (string) $raw['control'] : null,
        ];
    }

    /**
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    public function decodeResponse(string $payload): array
    {
        $raw = $this->decode($payload);

        return [
            'status' => (int) ($raw['status'] ?? 500),
            'headers' => $this->stringMap(is_array($raw['headers'] ?? null) ? $raw['headers'] : []),
            'body' => $this->asBytes($raw['body'] ?? ''),
        ];
    }

    /**
     * Read one length-prefixed frame payload from a stream.
     *
     * @param  resource  $stream
     */
    public function readFrame($stream): string
    {
        $header = $this->readExact($stream, 4);
        $length = unpack('N', $header)[1];

        if ($length > self::MAX_FRAME_SIZE) {
            throw new RuntimeException("Frame length {$length} exceeds maximum ".self::MAX_FRAME_SIZE);
        }

        if ($length === 0) {
            return '';
        }

        return $this->readExact($stream, $length);
    }

    /**
     * Donor control path: assemble one frame with stream_select + absolute deadline.
     * Returns null on idle timeout (no bytes yet). Throws on hard errors / frame deadline.
     *
     * @param  resource  $stream
     * @param  callable(): void  $onTick  called on each idle select (reaper)
     */
    public function readFrameUntil($stream, int $absoluteDeadlineNs, int $idleSelectUs, callable $onTick): ?string
    {
        $header = '';
        while (strlen($header) < 4) {
            if (hrtime(true) >= $absoluteDeadlineNs) {
                throw new RuntimeException('Timed out reading protocol frame header.');
            }
            $chunk = $this->readAvailable($stream, 4 - strlen($header), $idleSelectUs, $onTick, $absoluteDeadlineNs);
            if ($chunk === null) {
                if ($header === '') {
                    return null; // idle: no frame started
                }
                continue; // partial header — keep waiting until absolute deadline
            }
            $header .= $chunk;
        }

        $length = unpack('N', $header)[1];
        if ($length > self::MAX_FRAME_SIZE) {
            throw new RuntimeException("Frame length {$length} exceeds maximum ".self::MAX_FRAME_SIZE);
        }
        if ($length === 0) {
            return '';
        }

        $body = '';
        while (strlen($body) < $length) {
            if (hrtime(true) >= $absoluteDeadlineNs) {
                throw new RuntimeException('Timed out reading protocol frame body.');
            }
            $chunk = $this->readAvailable(
                $stream,
                $length - strlen($body),
                $idleSelectUs,
                $onTick,
                $absoluteDeadlineNs,
            );
            if ($chunk === null) {
                continue;
            }
            $body .= $chunk;
        }

        return $body;
    }

    /**
     * @param  resource  $stream
     * @param  callable(): void  $onTick
     */
    private function readAvailable(
        $stream,
        int $max,
        int $idleSelectUs,
        callable $onTick,
        int $absoluteDeadlineNs,
    ): ?string {
        $selectFailStreak = 0;
        while (true) {
            $now = hrtime(true);
            if ($now >= $absoluteDeadlineNs) {
                throw new RuntimeException('Timed out waiting for protocol frame data.');
            }
            $read = [$stream];
            $write = null;
            $except = null;
            if (! is_resource($stream)) {
                throw new RuntimeException('Protocol stream is not a resource.');
            }
            $remainUs = (int) max(1, min($idleSelectUs, intdiv($absoluteDeadlineNs - $now, 1_000)));
            $n = @stream_select($read, $write, $except, 0, $remainUs);
            if ($n === false) {
                $onTick();
                $meta = @stream_get_meta_data($stream);
                if (! empty($meta['eof']) || ! is_resource($stream)) {
                    throw new RuntimeException('Fatal stream_select failure on protocol read.');
                }
                // Bounded transient retries — permanent select errors must not spin 30s.
                $selectFailStreak++;
                if ($selectFailStreak >= 8) {
                    throw new RuntimeException('Repeated stream_select failures on protocol read.');
                }
                usleep(1_000);
                continue;
            }
            $selectFailStreak = 0;
            if ($n === 0 || $read === []) {
                $onTick();

                return null;
            }

            // Cap fread size; nonblocking stream returns partial without hanging.
            $chunk = @fread($stream, min($max, 16384));
            if ($chunk === false) {
                throw new RuntimeException('Socket read failed while reading protocol frame.');
            }
            if ($chunk === '') {
                $meta = stream_get_meta_data($stream);
                if (! empty($meta['eof'])) {
                    throw new RuntimeException('Socket closed while reading protocol frame.');
                }
                $onTick();

                return null;
            }

            return $chunk;
        }
    }

    /**
     * Blocking write for regular workers (no donor reaper ticks).
     *
     * @param  resource  $stream
     */
    public function writeFrame($stream, string $framed): void
    {
        $written = 0;
        $length = strlen($framed);

        while ($written < $length) {
            $chunk = $written === 0 ? $framed : substr($framed, $written);
            $n = @fwrite($stream, $chunk);

            if ($n === false || $n === 0) {
                $meta = stream_get_meta_data($stream);
                if (! empty($meta['timed_out'])) {
                    throw new RuntimeException('Timed out writing protocol frame to socket.');
                }
                if (! empty($meta['eof'])) {
                    throw new RuntimeException('Socket closed while writing protocol frame.');
                }

                $read = null;
                $write = [$stream];
                $except = null;
                $selected = @stream_select($read, $write, $except, 5);
                if ($selected === false || $selected === 0 || $write === []) {
                    throw new RuntimeException('Failed writing protocol frame to socket (peer not reading).');
                }

                continue;
            }

            $written += $n;
        }
    }

    /**
     * Donor control path: nonblocking write with select + reaper ticks + absolute deadline.
     *
     * @param  resource  $stream
     * @param  callable(): void  $onTick
     */
    public function writeFrameUntil($stream, string $framed, int $absoluteDeadlineNs, callable $onTick): void
    {
        $written = 0;
        $length = strlen($framed);
        $selectFailStreak = 0;

        while ($written < $length) {
            $now = hrtime(true);
            if ($now >= $absoluteDeadlineNs) {
                throw new RuntimeException('Timed out writing protocol frame to socket.');
            }
            if (! is_resource($stream)) {
                throw new RuntimeException('Protocol stream is not a resource.');
            }

            // Poll writability with a timeout capped by the remaining deadline.
            $remainUs = (int) max(1, min(200_000, intdiv($absoluteDeadlineNs - $now, 1_000)));
            $read = null;
            $write = [$stream];
            $except = null;
            $selected = @stream_select($read, $write, $except, 0, $remainUs);
            $onTick();
            if ($selected === false) {
                if (! is_resource($stream) || ! empty(stream_get_meta_data($stream)['eof'])) {
                    throw new RuntimeException('Fatal stream_select failure on protocol write.');
                }
                $selectFailStreak++;
                if ($selectFailStreak >= 8) {
                    throw new RuntimeException('Repeated stream_select failures on protocol write.');
                }
                usleep(1_000);
                continue;
            }
            $selectFailStreak = 0;
            if ($selected === 0 || $write === []) {
                continue;
            }

            // Bounded chunk so a large fwrite cannot block a nonblocking stream forever.
            $want = min(16384, $length - $written);
            $chunk = substr($framed, $written, $want);
            $n = @fwrite($stream, $chunk);

            if ($n === false) {
                throw new RuntimeException('Socket write failed while writing protocol frame.');
            }
            if ($n === 0) {
                $meta = stream_get_meta_data($stream);
                if (! empty($meta['eof'])) {
                    throw new RuntimeException('Socket closed while writing protocol frame.');
                }
                continue;
            }

            $written += $n;
        }
    }

    /**
     * @param  array<string, mixed>  $map
     */
    private function frame(array $map): string
    {
        if ($this->useExt) {
            $payload = msgpack_pack($map);
        } else {
            $packed = [];
            foreach ($map as $key => $value) {
                if (is_array($value) && $this->isStringMap($value)) {
                    $packed[$key] = new Map($value);
                } elseif (is_string($value) && ($key === 'body')) {
                    $packed[$key] = new Bin($value);
                } else {
                    $packed[$key] = $value;
                }
            }
            if (isset($map['files']) && is_array($map['files'])) {
                $files = [];
                foreach ($map['files'] as $file) {
                    $files[] = is_array($file) ? new Map($file) : $file;
                }
                $packed['files'] = $files;
            }
            $payload = $this->packer->pack(new Map($packed));
        }

        $len = strlen($payload);

        if ($len > self::MAX_FRAME_SIZE) {
            throw new RuntimeException("Encoded frame length {$len} exceeds maximum ".self::MAX_FRAME_SIZE);
        }

        return pack('N', $len).$payload;
    }

    /**
     * @param  array<mixed, mixed>  $map
     */
    private function isStringMap(array $map): bool
    {
        foreach ($map as $key => $value) {
            if (! is_string($key) || is_array($value)) {
                return false;
            }
        }

        return true;
    }

    /**
     * @param  array<mixed, mixed>  $map
     * @return array<string, string>
     */
    private function stringMap(array $map): array
    {
        $out = [];
        foreach ($map as $key => $value) {
            if (is_array($value)) {
                $value = implode(', ', array_map(static fn ($v) => (string) $v, $value));
            }
            $out[(string) $key] = (string) $value;
        }

        return $out;
    }

    private function asBytes(mixed $value): string
    {
        if (is_string($value)) {
            return $value;
        }

        if (is_array($value)) {
            return pack('C*', ...array_map(static fn ($b) => (int) $b, $value));
        }

        return (string) $value;
    }

    /**
     * @param  resource  $stream
     */
    private function readExact($stream, int $n): string
    {
        $buf = '';

        while (strlen($buf) < $n) {
            $chunk = fread($stream, $n - strlen($buf));
            if ($chunk === false || $chunk === '') {
                throw new RuntimeException('Socket closed while reading protocol frame.');
            }
            $buf .= $chunk;
        }

        return $buf;
    }
}
