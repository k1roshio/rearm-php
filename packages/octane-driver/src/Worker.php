<?php

declare(strict_types=1);

namespace Rearm\Octane;

use Illuminate\Foundation\Application;
use Illuminate\Http\Request;
use Illuminate\Http\UploadedFile;
use Laravel\Octane\ApplicationFactory;
use Laravel\Octane\ApplicationGateway;
use Laravel\Octane\CurrentApplication;
use Laravel\Octane\Events\WorkerStarting;
use RuntimeException;
use Symfony\Component\HttpFoundation\Response as SymfonyResponse;
use Throwable;

/**
 * Long-lived PHP worker: listens on a Unix socket, boots Laravel once, serves
 * length-prefixed MessagePack frames from the Rearm Rust server.
 *
 * Socket contract: PHP listens on REARM_SOCK; Rust connects and keeps the
 * connection (keep-alive). Frames: [u32 BE length][msgpack].
 */
final class Worker
{
    private Protocol $protocol;

    private ?Application $app = null;

    private bool $shouldStop = false;

    /**
     * Optional non-Laravel request handler (echo-worker). Survives into forked children.
     *
     * @var (callable(array): array{status: int, headers: array<string, string>, body: string})|null
     */
    private $requestHandler = null;

    /**
     * Connection bags kept alive after fork so PDO/Redis __destruct does not
     * attempt I/O on inherited sockets (that hangs the child).
     *
     * @var list<mixed>
     */
    private static array $orphanedAfterFork = [];

    /**
     * Pending fork operations awaiting Rust ACK/Abort (op_id → child pid).
     * Donor remains authoritative for signal/reap until terminal outcome.
     *
     * @var array<string, int>
     */
    private array $pendingForks = [];

    /**
     * Pending children already waitpid'd by SIGCHLD (op_id → true).
     * PID must not be signaled again; Abort treats as aborted_reaped.
     *
     * @var array<string, bool>
     */
    private array $pendingAlreadyReaped = [];

    /**
     * Terminal tombstones (op_id → payload). Evicted only after Rust fork-forget
     * or when over limit for never_created only — never silent-drop committed.
     *
     * @var array<string, array{outcome: string, pid: ?int, reaped: bool, epoch: int, seq: int, rust_acked: bool}>
     */
    private array $forkTombstones = [];

    private const FORK_TOMBSTONE_LIMIT = 4096;

    /** Process-local epoch; bumps conceptually on donor restart (new process). */
    private int $donorEpoch;

    private int $forkSeq = 0;

    public function __construct(
        private readonly string $appRoot,
        /** Mutable: forked children rebind to a new UDS path. */
        private string $socketPath,
        ?Protocol $protocol = null,
    ) {
        $this->protocol = $protocol ?? new Protocol;
        $this->donorEpoch = random_int(1, PHP_INT_MAX);
    }

    /**
     * Boot Laravel (once) and serve until shutdown control or socket close.
     */
    public function run(): int
    {
        ignore_user_abort(true);
        set_time_limit(0);

        $this->bootApplication();
        $this->serve();

        return 0;
    }

    /**
     * Same accept/read/write loop without assuming Laravel is already booted.
     * Used by echo-worker after injecting a custom request handler via subclassing
     * is not needed — prefer {@see runWithHandler()}.
     *
     * @param  callable(array): array{status: int, headers: array<string, string>, body: string}  $handler
     */
    public function runWithHandler(callable $handler): int
    {
        $this->requestHandler = $handler;
        // Echo/donor paths skip bootApplication — still need SIGCHLD reaping.
        if ($this->isDonorProcess()) {
            $this->installChildReaper();
        }
        $server = $this->listen();

        try {
            while (! $this->shouldStop) {
                $connection = @stream_socket_accept($server, -1);
                if ($connection === false) {
                    continue;
                }

                stream_set_blocking($connection, true);
                // Keep-alive UDS: do not idle-timeout the Rust connection (default
                // socket timeout closes it and triggers Broken-pipe worker restarts).
                stream_set_timeout($connection, PHP_INT_MAX);
                stream_set_write_buffer($connection, 0);

                try {
                    $this->serveConnection($connection, $server, $handler);
                } finally {
                    if (is_resource($connection)) {
                        fclose($connection);
                    }
                }
            }
        } finally {
            if (is_resource($server)) {
                fclose($server);
            }
            $this->unlinkSocket();
        }

        return 0;
    }

    private function bootApplication(): void
    {
        $basePath = realpath($this->appRoot) ?: $this->appRoot;

        if (! is_dir($basePath)) {
            throw new RuntimeException("REARM_APP_ROOT is not a directory: {$this->appRoot}");
        }

        $_ENV['LARAVEL_OCTANE'] = '1';
        $_SERVER['LARAVEL_OCTANE'] = '1';
        putenv('LARAVEL_OCTANE=1');

        if (class_exists(ApplicationFactory::class)) {
            $this->app = (new ApplicationFactory($basePath))->createApplication();
        } else {
            $bootstrap = $basePath.DIRECTORY_SEPARATOR.'bootstrap'.DIRECTORY_SEPARATOR.'app.php';
            if (! is_file($bootstrap)) {
                throw new RuntimeException("Laravel bootstrap not found at {$bootstrap}");
            }

            $app = require $bootstrap;
            if (! $app instanceof Application) {
                throw new RuntimeException('bootstrap/app.php must return an Application instance.');
            }

            if (method_exists($app, 'make')) {
                $kernel = $app->make(\Illuminate\Contracts\Console\Kernel::class);
                $kernel->bootstrap();
            }

            $this->app = $app;
        }

        $this->afterBoot($this->app);
    }

    /**
     * Match Octane worker boot: fire WorkerStarting and warm the default PDO.
     * Donor skips DB warm so forked children inherit no live sockets.
     */
    private function afterBoot(Application $app): void
    {
        if (class_exists(WorkerStarting::class) && $app->bound('events')) {
            $app['events']->dispatch(new WorkerStarting($app));
        }

        if ($this->isDonorProcess()) {
            $this->installChildReaper();

            return;
        }

        // Keep one live DB connection per worker process (pairs with disabling
        // DisconnectFromDatabases in config/octane.php).
        try {
            if ($app->bound('db')) {
                $app->make('db')->connection()->getPdo();
            }
        } catch (Throwable $e) {
            fwrite(STDERR, '[rearm-worker] db warm failed: '.$e->getMessage()."\n");
        }
    }

    /**
     * Donor is the real parent of pcntl_fork children — reap them here.
     * Rust must not waitpid those PIDs (ECHILD even while the child is alive).
     *
     * Pending ops: if SIGCHLD reaps first, mark pendingAlreadyReaped — never
     * posix_kill that PID again (PID reuse hazard).
     */
    private function installChildReaper(): void
    {
        if (! function_exists('pcntl_async_signals') || ! function_exists('pcntl_signal')) {
            return;
        }

        pcntl_async_signals(true);
        $self = $this;
        pcntl_signal(SIGCHLD, static function () use ($self): void {
            $self->reapDonorChildren();
        });
    }

    private function reapDonorChildren(): void
    {
        if (! function_exists('pcntl_waitpid')) {
            return;
        }
        while (true) {
            $status = 0;
            $pid = @pcntl_waitpid(-1, $status, WNOHANG);
            if ($pid === 0 || $pid === -1) {
                break;
            }
            $opId = array_search($pid, $this->pendingForks, true);
            if (is_string($opId)) {
                $this->pendingAlreadyReaped[$opId] = true;
                fwrite(STDERR, "[rearm-worker] donor SIGCHLD reaped pending op={$opId} pid={$pid}\n");
            } else {
                fwrite(STDERR, "[rearm-worker] donor reaped committed/other child pid={$pid}\n");
            }
        }
    }

    private function isDonorProcess(): bool
    {
        $role = getenv('REARM_WORKER_ROLE') ?: ($_SERVER['REARM_WORKER_ROLE'] ?? '');
        if (is_string($role) && strcasecmp($role, 'donor') === 0) {
            return true;
        }

        return str_contains($this->socketPath, 'donor-');
    }

    private function serve(): void
    {
        $this->runWithHandler(fn (array $request): array => $this->handleLaravelRequest($request));
    }

    /**
     * @param  resource  $server
     * @return resource
     */
    private function listen()
    {
        $this->unlinkSocket();

        $dir = dirname($this->socketPath);
        if (! is_dir($dir) && ! mkdir($dir, 0700, true) && ! is_dir($dir)) {
            throw new RuntimeException("Unable to create socket directory: {$dir}");
        }
        @chmod($dir, 0700);

        $server = @stream_socket_server(
            'unix://'.$this->socketPath,
            $errno,
            $errstr,
        );

        if ($server === false) {
            throw new RuntimeException("Failed to listen on {$this->socketPath}: [{$errno}] {$errstr}");
        }

        // Owner-only: rearm-server and the worker must share the same UID.
        chmod($this->socketPath, 0600);

        return $server;
    }

    /**
     * @param  resource  $connection
     * @param  resource  $server
     * @param  callable(array): array{status: int, headers: array<string, string>, body: string}  $handler
     */
    private function serveConnection($connection, $server, callable $handler): void
    {
        while (! $this->shouldStop) {
            try {
                $payload = $this->protocol->readFrame($connection);
            } catch (Throwable) {
                break;
            }

            $request = $this->protocol->decodeRequest($payload);
            $control = $request['control'] ?? null;
            $shutdown = $control === 'shutdown';

            if ($shutdown && $request['method'] === '' && $request['uri'] === '') {
                $this->shouldStop = true;
                break;
            }

            if ($control === 'fork') {
                $forked = $this->handleForkControl($request, $server, $connection);
                if ($forked === null) {
                    // Child process: parent connection/server already closed; never return.
                    exit(0);
                }
                $response = $forked;
            } elseif ($control === 'fork-abort') {
                $response = $this->handleForkAbortControl($request);
            } elseif ($control === 'fork-ack') {
                $response = $this->handleForkAckControl($request);
            } elseif ($control === 'fork-status') {
                $response = $this->handleForkStatusControl($request);
            } elseif ($control === 'fork-forget') {
                $response = $this->handleForkForgetControl($request);
            } else {
                try {
                    $response = $handler($request);
                } catch (Throwable $e) {
                    $response = [
                        'status' => 500,
                        'headers' => ['content-type' => 'text/plain; charset=UTF-8'],
                        'body' => 'Internal Server Error',
                    ];
                    fwrite(STDERR, '[rearm-worker] '.$e->getMessage()."\n".$e->getTraceAsString()."\n");
                }
            }

            try {
                $this->protocol->writeFrame($connection, $this->protocol->encodeResponse($response));
            } catch (Throwable $e) {
                fwrite(STDERR, '[rearm-worker] write failed: '.$e->getMessage()."\n");
                break;
            }

            if ($shutdown) {
                $this->shouldStop = true;
                break;
            }
        }
    }

    /**
     * Donor/control path: fork a warm child listening on a new UDS.
     *
     * @param  array{headers?: array<string, string>}  $request
     * @param  resource  $server
     * @param  resource  $connection
     * @return array{status: int, headers: array<string, string>, body: string}|null
     *         Parent returns a response frame; child returns null after taking over.
     */
    private function handleForkControl(array $request, $server, $connection): ?array
    {
        $headers = $request['headers'] ?? [];
        $sock = $this->headerValue($headers, 'rearm-fork-sock');
        $workerId = $this->headerValue($headers, 'rearm-fork-id');
        $opId = $this->headerValue($headers, 'rearm-fork-op');

        if ($sock === '' || $opId === '' || ! function_exists('pcntl_fork')) {
            $error = match (true) {
                $sock === '' => 'missing rearm-fork-sock',
                $opId === '' => 'missing rearm-fork-op',
                default => 'pcntl_fork unavailable',
            };

            return [
                'status' => 500,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode(['ok' => false, 'error' => $error], JSON_THROW_ON_ERROR),
            ];
        }

        if (isset($this->forkTombstones[$opId])) {
            $tomb = $this->forkTombstones[$opId];

            return [
                'status' => 200,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'pid' => $tomb['pid'],
                    'operation_id' => $opId,
                    'outcome' => $tomb['outcome'],
                    'reaped' => $tomb['reaped'],
                    'epoch' => $tomb['epoch'],
                    'replay' => true,
                    'tombstone' => true,
                    'error' => 'operation_id already terminal; use STATUS',
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if (isset($this->pendingForks[$opId])) {
            // Idempotent: do not fork twice for the same operation_id.
            return [
                'status' => 200,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => true,
                    'pid' => $this->pendingForks[$opId],
                    'operation_id' => $opId,
                    'outcome' => 'pending',
                    'epoch' => $this->donorEpoch,
                    'replay' => true,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if (count($this->forkTombstones) >= self::FORK_TOMBSTONE_LIMIT) {
            $this->gcConfirmedTombstones();
            if (count($this->forkTombstones) >= self::FORK_TOMBSTONE_LIMIT) {
                return [
                    'status' => 503,
                    'headers' => ['content-type' => 'application/json'],
                    'body' => json_encode([
                        'ok' => false,
                        'operation_id' => $opId,
                        'outcome' => 'unknown',
                        'epoch' => $this->donorEpoch,
                        'error' => 'fork tombstone capacity exhausted',
                    ], JSON_THROW_ON_ERROR),
                ];
            }
        }

        // Snapshot donor UDS FDs before fork — child must drop them (listen race).
        $donorSockPath = $this->socketPath;
        $inheritedFds = $this->unixSocketFdsForPath($donorSockPath);

        // Pin: block SIGCHLD until pendingForks[op]=pid is registered so a
        // fast-exiting child cannot be waitpid'd as "other" before bookkeeping.
        $sigBlocked = false;
        if (function_exists('pcntl_sigprocmask')) {
            $sigBlocked = @pcntl_sigprocmask(SIG_BLOCK, [SIGCHLD]);
        }

        $pid = pcntl_fork();
        if ($pid === -1) {
            if ($sigBlocked) {
                @pcntl_sigprocmask(SIG_UNBLOCK, [SIGCHLD]);
            }
            $this->rememberForkTombstone($opId, 'never_created', null, true);

            return [
                'status' => 500,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'error' => 'pcntl_fork failed',
                    'operation_id' => $opId,
                    'outcome' => 'never_created',
                    'epoch' => $this->donorEpoch,
                    'reaped' => true,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if ($pid === 0) {
            // Child: unblock inherited mask before serve.
            if (function_exists('pcntl_sigprocmask')) {
                @pcntl_sigprocmask(SIG_UNBLOCK, [SIGCHLD]);
            }
            // Child: hard-drop donor FDs, rebind identity, listen on $sock.
            try {
                fwrite(STDERR, '[rearm-worker] child enter pid='.getmypid()." sock={$sock} op={$opId}\n");
                fflush(STDERR);

                // 1) Abortive close of inherited donor streams (no PHP fclose flush).
                $this->detachInheritedStream($connection);
                $this->detachInheritedStream($server);
                // Keep refs so destructors do not re-enter closed wrappers.
                self::$orphanedAfterFork[] = $connection;
                self::$orphanedAfterFork[] = $server;

                // 2) Drop any leftover FDs still bound to the donor UDS path.
                $this->hardCloseFds(array_merge(
                    $inheritedFds,
                    $this->unixSocketFdsForPath($donorSockPath),
                ));

                // 3) Worker identity (fork otherwise keeps donor environ).
                $this->socketPath = $sock;
                putenv('REARM_SOCK='.$sock);
                $_ENV['REARM_SOCK'] = $sock;
                $_SERVER['REARM_SOCK'] = $sock;
                putenv('REARM_WORKER_ROLE=worker');
                $_ENV['REARM_WORKER_ROLE'] = 'worker';
                $_SERVER['REARM_WORKER_ROLE'] = 'worker';
                putenv('REARM_FORK_OP='.$opId);
                $_ENV['REARM_FORK_OP'] = $opId;
                $_SERVER['REARM_FORK_OP'] = $opId;
                if ($workerId !== '') {
                    putenv('REARM_WORKER_ID='.$workerId);
                    $_ENV['REARM_WORKER_ID'] = $workerId;
                    $_SERVER['REARM_WORKER_ID'] = $workerId;
                }

                $this->resetConnectionsAfterFork();
                fwrite(STDERR, '[rearm-worker] forked child ready sock='.$sock." id={$workerId} op={$opId}\n");
                fflush(STDERR);

                $this->serveAsForkedChild();
            } catch (Throwable $e) {
                fwrite(STDERR, '[rearm-worker] forked child failed: '.$e->getMessage()."\n".$e->getTraceAsString()."\n");
                fflush(STDERR);
                exit(1);
            }

            return null;
        }

        $this->pendingForks[$opId] = $pid;
        if ($sigBlocked) {
            @pcntl_sigprocmask(SIG_UNBLOCK, [SIGCHLD]);
        }
        fwrite(STDERR, "[rearm-worker] donor forked child pid={$pid} sock={$sock} op={$opId}\n");
        fflush(STDERR);

        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode([
                'ok' => true,
                'pid' => $pid,
                'operation_id' => $opId,
                'outcome' => 'pending',
                'epoch' => $this->donorEpoch,
            ], JSON_THROW_ON_ERROR),
        ];
    }

    /**
     * @param  array{headers?: array<string, string>}  $request
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleForkAbortControl(array $request): array
    {
        $opId = $this->headerValue($request['headers'] ?? [], 'rearm-fork-op');
        if ($opId === '') {
            return [
                'status' => 400,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'error' => 'missing rearm-fork-op',
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if (isset($this->forkTombstones[$opId])) {
            $tomb = $this->forkTombstones[$opId];
            $ok = in_array($tomb['outcome'], ['aborted_reaped', 'never_created'], true)
                && ($tomb['outcome'] !== 'aborted_reaped' || $tomb['reaped'] === true);

            return [
                'status' => $ok ? 200 : 409,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => $ok,
                    'operation_id' => $opId,
                    'outcome' => $tomb['outcome'],
                    'pid' => $tomb['pid'],
                    'reaped' => $tomb['reaped'],
                    'epoch' => $tomb['epoch'],
                    'replay' => true,
                    'tombstone' => true,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if (! isset($this->pendingForks[$opId])) {
            // Missing pending ≠ NeverCreated (could be GC'd / wrong epoch / lost).
            return [
                'status' => 404,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                    'aborted' => false,
                    'error' => 'no pending or tombstone for abort',
                ], JSON_THROW_ON_ERROR),
            ];
        }

        $pid = $this->pendingForks[$opId];
        $killed = false;
        $reaped = false;
        $outcome = 'unknown';

        if (! is_int($pid) || $pid <= 0) {
            unset($this->pendingForks[$opId], $this->pendingAlreadyReaped[$opId]);
            $this->rememberForkTombstone($opId, 'never_created', null, true);
            $outcome = 'never_created';
            $reaped = true;
        } elseif (! function_exists('posix_kill') || ! function_exists('pcntl_waitpid')) {
            $outcome = 'unknown';
            fwrite(STDERR, "[rearm-worker] donor abort op={$opId} pid={$pid} missing posix/pcntl\n");
        } else {
            // Block SIGCHLD across check+kill+wait so reap cannot free the PID mid-window.
            $sigBlocked = function_exists('pcntl_sigprocmask') && @pcntl_sigprocmask(SIG_BLOCK, [SIGCHLD]);
            try {
                if (! empty($this->pendingAlreadyReaped[$opId])) {
                    $reaped = true;
                    fwrite(STDERR, "[rearm-worker] donor abort op={$opId} pid={$pid} already-reaped-by-sigchld\n");
                } else {
                    $killed = @posix_kill($pid, SIGKILL);
                    $deadline = hrtime(true) + 2_000_000_000; // 2s monotonic ns
                    while (hrtime(true) < $deadline) {
                        $status = 0;
                        $waited = @pcntl_waitpid($pid, $status, WNOHANG);
                        if ($waited === $pid) {
                            $reaped = true;
                            break;
                        }
                        if ($waited === -1) {
                            // ECHILD without our waitpid success → Unknown (PID may be wrong).
                            break;
                        }
                        usleep(20_000);
                    }
                }
            } finally {
                if ($sigBlocked) {
                    @pcntl_sigprocmask(SIG_UNBLOCK, [SIGCHLD]);
                }
            }
            if ($reaped) {
                unset($this->pendingForks[$opId], $this->pendingAlreadyReaped[$opId]);
                $this->rememberForkTombstone($opId, 'aborted_reaped', $pid, true);
                $outcome = 'aborted_reaped';
            } else {
                $outcome = 'pending';
            }
            fwrite(STDERR, "[rearm-worker] donor abort op={$opId} pid={$pid} killed=".($killed ? '1' : '0')." reaped=".($reaped ? '1' : '0')." outcome={$outcome}\n");
        }

        $ok = ($outcome === 'aborted_reaped' && $reaped) || $outcome === 'never_created';

        return [
            'status' => $ok ? 200 : 409,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode([
                'ok' => $ok,
                'operation_id' => $opId,
                'outcome' => $outcome,
                'epoch' => $this->donorEpoch,
                'aborted' => true,
                'pid' => $pid,
                'killed' => $killed,
                'reaped' => $reaped,
            ], JSON_THROW_ON_ERROR),
        ];
    }

    /**
     * @param  array{headers?: array<string, string>}  $request
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleForkAckControl(array $request): array
    {
        $opId = $this->headerValue($request['headers'] ?? [], 'rearm-fork-op');
        if ($opId === '') {
            return [
                'status' => 400,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode(['ok' => false, 'error' => 'missing rearm-fork-op', 'outcome' => 'unknown'], JSON_THROW_ON_ERROR),
            ];
        }

        if (isset($this->forkTombstones[$opId])) {
            $tomb = $this->forkTombstones[$opId];
            $committed = $tomb['outcome'] === 'committed';

            return [
                'status' => $committed ? 200 : 409,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => $committed,
                    'operation_id' => $opId,
                    'outcome' => $tomb['outcome'],
                    'acked' => $committed,
                    'pid' => $tomb['pid'],
                    'epoch' => $tomb['epoch'],
                    'reaped' => $tomb['reaped'],
                    'replay' => true,
                    'tombstone' => true,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if (! isset($this->pendingForks[$opId])) {
            return [
                'status' => 404,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                    'error' => 'no pending fork for ACK',
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if (! empty($this->pendingAlreadyReaped[$opId])) {
            // Child already exited — refuse commit of a dead worker.
            return [
                'status' => 409,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => 'pending',
                    'epoch' => $this->donorEpoch,
                    'error' => 'pending child already exited before ACK',
                    'reaped' => true,
                    'pid' => $this->pendingForks[$opId],
                ], JSON_THROW_ON_ERROR),
            ];
        }

        $pid = $this->pendingForks[$opId];
        unset($this->pendingForks[$opId], $this->pendingAlreadyReaped[$opId]);
        $this->rememberForkTombstone($opId, 'committed', $pid, false);
        fwrite(STDERR, "[rearm-worker] donor ack op={$opId} pid={$pid}\n");

        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode([
                'ok' => true,
                'operation_id' => $opId,
                'outcome' => 'committed',
                'acked' => true,
                'pid' => $pid,
                'epoch' => $this->donorEpoch,
                'reaped' => false,
            ], JSON_THROW_ON_ERROR),
        ];
    }

    /**
     * Status lookup for lost-ACK reconciliation (same op_id).
     *
     * @param  array{headers?: array<string, string>}  $request
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleForkStatusControl(array $request): array
    {
        $opId = $this->headerValue($request['headers'] ?? [], 'rearm-fork-op');
        if ($opId === '') {
            return [
                'status' => 400,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'error' => 'missing rearm-fork-op',
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                ], JSON_THROW_ON_ERROR),
            ];
        }
        if (isset($this->forkTombstones[$opId])) {
            $tomb = $this->forkTombstones[$opId];

            return [
                'status' => 200,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => true,
                    'operation_id' => $opId,
                    'outcome' => $tomb['outcome'],
                    'pid' => $tomb['pid'],
                    'reaped' => $tomb['reaped'],
                    'epoch' => $tomb['epoch'],
                ], JSON_THROW_ON_ERROR),
            ];
        }
        if (isset($this->pendingForks[$opId])) {
            $already = ! empty($this->pendingAlreadyReaped[$opId]);

            return [
                'status' => 200,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => true,
                    'operation_id' => $opId,
                    'outcome' => 'pending',
                    'pid' => $this->pendingForks[$opId],
                    'reaped' => $already,
                    'epoch' => $this->donorEpoch,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        return [
            'status' => 404,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode([
                'ok' => false,
                'operation_id' => $opId,
                'outcome' => 'unknown',
                'epoch' => $this->donorEpoch,
            ], JSON_THROW_ON_ERROR),
        ];
    }

    /**
     * Rust confirms it accepted a terminal outcome — allows tombstone GC.
     *
     * @param  array{headers?: array<string, string>}  $request
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleForkForgetControl(array $request): array
    {
        $opId = $this->headerValue($request['headers'] ?? [], 'rearm-fork-op');
        if ($opId === '' || ! isset($this->forkTombstones[$opId])) {
            return [
                'status' => 404,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                ], JSON_THROW_ON_ERROR),
            ];
        }
        $prior = $this->forkTombstones[$opId]['outcome'];
        $this->forkTombstones[$opId]['rust_acked'] = true;
        $this->gcConfirmedTombstones();

        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode([
                'ok' => true,
                'operation_id' => $opId,
                'outcome' => $prior,
                'epoch' => $this->donorEpoch,
                'forgotten' => ! isset($this->forkTombstones[$opId]),
            ], JSON_THROW_ON_ERROR),
        ];
    }

    /**
     * @param  ?int  $pid
     */
    private function rememberForkTombstone(string $opId, string $outcome, $pid, bool $reaped): void
    {
        $this->forkSeq++;
        $this->forkTombstones[$opId] = [
            'outcome' => $outcome,
            'pid' => $pid,
            'reaped' => $reaped,
            'epoch' => $this->donorEpoch,
            'seq' => $this->forkSeq,
            'rust_acked' => false,
        ];
    }

    private function gcConfirmedTombstones(): void
    {
        foreach ($this->forkTombstones as $opId => $tomb) {
            if (! empty($tomb['rust_acked'])) {
                unset($this->forkTombstones[$opId]);
            }
        }
        // Never silently drop unconfirmed committed/aborted records.
        if (count($this->forkTombstones) > self::FORK_TOMBSTONE_LIMIT) {
            foreach ($this->forkTombstones as $opId => $tomb) {
                if (($tomb['outcome'] ?? '') === 'never_created' && ! empty($tomb['rust_acked'])) {
                    unset($this->forkTombstones[$opId]);
                }
                if (count($this->forkTombstones) <= self::FORK_TOMBSTONE_LIMIT) {
                    break;
                }
            }
        }
    }

    /**
     * @param  array<string, string>  $headers
     */
    private function headerValue(array $headers, string $name): string
    {
        foreach ($headers as $key => $value) {
            if (strcasecmp((string) $key, $name) === 0) {
                return trim((string) $value);
            }
        }

        return '';
    }

    /**
     * Abortive close of an inherited stream. Plain fclose() flushes and hangs
     * after pcntl_fork; socket_close + SO_LINGER=0 drops the FD immediately.
     *
     * @param  resource|null  $stream
     */
    private function detachInheritedStream(mixed $stream): void
    {
        if (! is_resource($stream)) {
            return;
        }

        if (! function_exists('socket_import_stream') || ! function_exists('socket_close')) {
            return;
        }

        $socket = @socket_import_stream($stream);
        if ($socket === false) {
            return;
        }

        if (defined('SO_LINGER') && defined('SOL_SOCKET')) {
            @socket_set_option($socket, SOL_SOCKET, SO_LINGER, [
                'l_onoff' => 1,
                'l_linger' => 0,
            ]);
        }
        @socket_close($socket);
    }

    /**
     * FDs in this process whose Unix path is $path (listen and accepted).
     *
     * @return list<int>
     */
    private function unixSocketFdsForPath(string $path): array
    {
        if ($path === '' || ! is_dir('/proc/self/fd')) {
            return [];
        }

        $inodes = [];
        $unix = @file('/proc/net/unix');
        if (is_array($unix)) {
            foreach ($unix as $i => $line) {
                if ($i === 0) {
                    continue;
                }
                $parts = preg_split('/\s+/', trim($line));
                if ($parts === false || count($parts) < 8) {
                    continue;
                }
                if (($parts[7] ?? '') === $path) {
                    $inodes[$parts[6]] = true;
                }
            }
        }

        if ($inodes === []) {
            return [];
        }

        $fds = [];
        foreach (scandir('/proc/self/fd') ?: [] as $name) {
            if (! ctype_digit($name)) {
                continue;
            }
            $fd = (int) $name;
            if ($fd < 3) {
                continue;
            }
            $target = @readlink('/proc/self/fd/'.$name);
            if (! is_string($target) || ! str_starts_with($target, 'socket:[')) {
                continue;
            }
            if (preg_match('/socket:\[(\d+)\]/', $target, $m) !== 1) {
                continue;
            }
            if (isset($inodes[$m[1]])) {
                $fds[] = $fd;
            }
        }

        return array_values(array_unique($fds));
    }

    /**
     * libc close() — safe after fork. Never use PHP stream fclose here.
     *
     * @param  list<int>  $fds
     */
    private function hardCloseFds(array $fds): void
    {
        $fds = array_values(array_unique(array_filter(
            $fds,
            static fn (int $fd): bool => $fd >= 3,
        )));
        if ($fds === []) {
            return;
        }

        if (! extension_loaded('ffi') || ! class_exists(\FFI::class)) {
            fwrite(STDERR, '[rearm-worker] ffi unavailable; inherited FDs may leak: '.implode(',', $fds)."\n");
            fflush(STDERR);

            return;
        }

        try {
            /** @var \FFI&object{close: callable(int): int} $libc */
            $libc = \FFI::cdef('int close(int fd);', 'libc.so.6');
            foreach ($fds as $fd) {
                $libc->close($fd);
            }
        } catch (Throwable $e) {
            fwrite(STDERR, '[rearm-worker] hardCloseFds: '.$e->getMessage()."\n");
            fflush(STDERR);
        }
    }

    /**
     * Drop cached DB/Redis handles without I/O. Calling disconnect() or
     * allowing PDO/Redis __destruct after fork hangs on inherited sockets.
     * Orphan the old bags so destructors never run in the child.
     */
    private function resetConnectionsAfterFork(): void
    {
        if ($this->app === null) {
            return;
        }

        try {
            if ($this->app->bound('db')) {
                $manager = $this->app->make('db');
                $prop = new \ReflectionProperty($manager, 'connections');
                self::$orphanedAfterFork[] = $prop->getValue($manager);
                $prop->setValue($manager, []);
            }
        } catch (Throwable $e) {
            fwrite(STDERR, '[rearm-worker] post-fork db reset: '.$e->getMessage()."\n");
        }

        try {
            if ($this->app->bound('redis')) {
                $factory = $this->app->make('redis');
                $prop = new \ReflectionProperty($factory, 'connections');
                self::$orphanedAfterFork[] = $prop->getValue($factory);
                $prop->setValue($factory, []);
            }
        } catch (Throwable $e) {
            fwrite(STDERR, '[rearm-worker] post-fork redis reset: '.$e->getMessage()."\n");
        }
    }

    /**
     * Child-only accept loop on the new socket path.
     */
    private function serveAsForkedChild(): void
    {
        $this->shouldStop = false;
        $server = $this->listen();

        try {
            while (! $this->shouldStop) {
                $connection = @stream_socket_accept($server, -1);
                if ($connection === false) {
                    continue;
                }

                stream_set_blocking($connection, true);
                // Keep-alive UDS: do not idle-timeout the Rust connection.
                stream_set_timeout($connection, PHP_INT_MAX);
                stream_set_write_buffer($connection, 0);

                try {
                    $handler = $this->requestHandler
                        ?? fn (array $request): array => $this->handleLaravelRequest($request);
                    $this->serveConnection($connection, $server, $handler);
                } finally {
                    if (is_resource($connection)) {
                        fclose($connection);
                    }
                }
            }
        } finally {
            if (is_resource($server)) {
                fclose($server);
            }
            $this->unlinkSocket();
        }
    }

    /**
     * @param  array{
     *     method: string,
     *     uri: string,
     *     headers: array<string, string>,
     *     remote_addr: string,
     *     body: string,
     *     form: array<string, string>|null,
     *     files: list<array{field: string, path: string, original_name: string, mime: string, size: int}>|null,
     *     control: string|null
     * }  $frame
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleLaravelRequest(array $frame): array
    {
        if ($this->app === null) {
            throw new RuntimeException('Application has not been booted.');
        }

        $request = $this->createRequest($frame);

        if (class_exists(ApplicationGateway::class) && class_exists(CurrentApplication::class)) {
            return $this->handleViaOctane($request);
        }

        return $this->handleViaApplication($request);
    }

    /**
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleViaOctane(Request $request): array
    {
        /** @var Application $app */
        $app = $this->app;

        // Same sandbox model as Laravel\Octane\Worker — clone is required for
        // request isolation; we keep the root app (and its PDO) intact.
        CurrentApplication::set($sandbox = clone $app);
        $gateway = new ApplicationGateway($app, $sandbox);

        try {
            // JSON/API bench paths do not echo; skip ob_* unless something leaks.
            $response = $gateway->handle($request);
            $gateway->terminate($request, $response);

            return $this->packSymfonyResponse($response);
        } finally {
            if (method_exists($sandbox, 'flush')) {
                $sandbox->flush();
            }

            // Matches Laravel\Octane\Worker: engines live on the root container.
            if ($app->bound('view.engine.resolver')) {
                $resolver = $app->make('view.engine.resolver');
                if (method_exists($resolver, 'forget')) {
                    $resolver->forget('blade');
                    $resolver->forget('php');
                }
            }

            CurrentApplication::set($app);
            unset($gateway, $sandbox, $request, $response);
        }
    }

    /**
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleViaApplication(Request $request): array
    {
        /** @var Application $app */
        $app = $this->app;

        try {
            if (method_exists($app, 'handleRequest')) {
                $response = $app->handleRequest($request);
            } else {
                $kernel = $app->make(\Illuminate\Contracts\Http\Kernel::class);
                $response = $kernel->handle($request);
                $kernel->terminate($request, $response);
            }

            return $this->packSymfonyResponse($response);
        } finally {
            if (method_exists($app, 'forgetInstance')) {
                $app->forgetInstance('request');
            }
        }
    }

    /**
     * @param  array{
     *     method: string,
     *     uri: string,
     *     headers: array<string, string>,
     *     remote_addr: string,
     *     body: string,
     *     form: array<string, string>|null,
     *     files: list<array{field: string, path: string, original_name: string, mime: string, size: int}>|null,
     *     control: string|null
     * }  $frame
     */
    private function createRequest(array $frame): Request
    {
        $uri = $frame['uri'] !== '' ? $frame['uri'] : '/';
        $method = strtoupper($frame['method'] !== '' ? $frame['method'] : 'GET');
        $headers = $frame['headers'];
        $parameters = $frame['form'] ?? [];
        $cookies = $this->parseCookies($headers['cookie'] ?? $headers['Cookie'] ?? null);
        $files = $this->createUploadedFiles($frame['files'] ?? []);
        $server = $this->buildServerBag($method, $uri, $headers, $frame['remote_addr']);
        $content = $frame['body'];

        $request = Request::create($uri, $method, $parameters, $cookies, $files, $server, $content);

        // Ensure uploaded files are visible as native Laravel uploads (test mode).
        if ($files !== []) {
            $request->files->replace($files);
        }

        return $request;
    }

    /**
     * @param  list<array{field: string, path: string, original_name: string, mime: string, size: int}>|null  $entries
     * @return array<string, UploadedFile|array<int, UploadedFile>>
     */
    private function createUploadedFiles(?array $entries): array
    {
        if ($entries === null || $entries === []) {
            return [];
        }

        $files = [];

        foreach ($entries as $entry) {
            $field = $entry['field'];
            $upload = new UploadedFile(
                $entry['path'],
                $entry['original_name'] !== '' ? $entry['original_name'] : basename($entry['path']),
                $entry['mime'] !== '' ? $entry['mime'] : null,
                UPLOAD_ERR_OK,
                true,
            );

            if (! array_key_exists($field, $files)) {
                $files[$field] = $upload;
                continue;
            }

            if (! is_array($files[$field])) {
                $files[$field] = [$files[$field]];
            }

            $files[$field][] = $upload;
        }

        return $files;
    }

    /**
     * @param  array<string, string>  $headers
     * @return array<string, mixed>
     */
    private function buildServerBag(string $method, string $uri, array $headers, string $remoteAddr): array
    {
        $parts = parse_url($uri) ?: [];
        $query = $parts['query'] ?? '';
        $path = $parts['path'] ?? '/';

        [$remoteIp, $remotePort] = $this->splitRemoteAddr($remoteAddr);
        $trustForwarded = $this->isTrustedProxy($remoteIp);

        $scheme = strtolower((string) ($headers['x-rearm-scheme'] ?? 'http'));
        $protocol = (string) ($headers['x-rearm-protocol'] ?? 'HTTP/1.1');
        if ($protocol === '') {
            $protocol = 'HTTP/1.1';
        }

        $server = [
            'REQUEST_METHOD' => $method,
            'REQUEST_URI' => $uri,
            'QUERY_STRING' => $query,
            'SERVER_PROTOCOL' => $protocol,
            'SERVER_SOFTWARE' => 'Rearm',
            'SCRIPT_NAME' => '/index.php',
            'SCRIPT_FILENAME' => $this->appRoot.DIRECTORY_SEPARATOR.'public'.DIRECTORY_SEPARATOR.'index.php',
            'DOCUMENT_ROOT' => $this->appRoot.DIRECTORY_SEPARATOR.'public',
            'REMOTE_ADDR' => $remoteIp,
            'REMOTE_PORT' => $remotePort,
            'SERVER_ADDR' => '127.0.0.1',
            'SERVER_PORT' => $scheme === 'https' ? '443' : '80',
            'HTTPS' => $scheme === 'https' ? 'on' : 'off',
            'PATH_INFO' => '',
            'PHP_SELF' => '/index.php'.$path,
        ];

        foreach ($headers as $name => $value) {
            $upper = strtoupper(str_replace('-', '_', $name));
            // Internal transport hints are not client HTTP_* headers.
            if (str_starts_with($upper, 'X_REARM_')) {
                continue;
            }
            $server['HTTP_'.$upper] = $value;

            if ($upper === 'CONTENT_TYPE') {
                $server['CONTENT_TYPE'] = $value;
            }
            if ($upper === 'CONTENT_LENGTH') {
                $server['CONTENT_LENGTH'] = $value;
            }
            if ($upper === 'HOST') {
                $host = $value;
                if (str_starts_with($host, '[') && str_contains($host, ']:')) {
                    $pos = strrpos($host, ']:');
                    $server['SERVER_NAME'] = substr($host, 0, $pos + 1);
                    $server['SERVER_PORT'] = substr($host, $pos + 2);
                } elseif (substr_count($host, ':') === 1) {
                    [$h, $p] = explode(':', $host, 2);
                    $server['SERVER_NAME'] = $h;
                    $server['SERVER_PORT'] = $p;
                } else {
                    $server['SERVER_NAME'] = $host;
                }
            }
            if ($trustForwarded && $upper === 'X_FORWARDED_PROTO' && strtolower($value) === 'https') {
                $server['HTTPS'] = 'on';
                if (($server['SERVER_PORT'] ?? '') === '80') {
                    $server['SERVER_PORT'] = '443';
                }
            }
        }

        return $server;
    }

    /**
     * Whether {@see $remoteIp} may supply X-Forwarded-* (REARM_TRUSTED_PROXIES).
     * Default: loopback only. Use "*" to trust all (not recommended).
     */
    private function isTrustedProxy(string $remoteIp): bool
    {
        $raw = getenv('REARM_TRUSTED_PROXIES');
        if ($raw === false || $raw === '') {
            return in_array($remoteIp, ['127.0.0.1', '::1'], true);
        }
        if (trim($raw) === '*') {
            return true;
        }

        foreach (explode(',', $raw) as $entry) {
            if (trim($entry) === $remoteIp) {
                return true;
            }
        }

        return false;
    }

    /**
     * @return array{0: string, 1: string}
     */
    private function splitRemoteAddr(string $remoteAddr): array
    {
        if ($remoteAddr === '') {
            return ['127.0.0.1', '0'];
        }

        if (str_starts_with($remoteAddr, '[') && str_contains($remoteAddr, ']:')) {
            $pos = strrpos($remoteAddr, ']:');
            return [substr($remoteAddr, 1, $pos - 1), substr($remoteAddr, $pos + 2)];
        }

        if (substr_count($remoteAddr, ':') === 1) {
            return explode(':', $remoteAddr, 2);
        }

        return [$remoteAddr, '0'];
    }

    /**
     * @return array<string, string>
     */
    private function parseCookies(?string $header): array
    {
        if ($header === null || $header === '') {
            return [];
        }

        $cookies = [];
        foreach (explode(';', $header) as $part) {
            $part = trim($part);
            if ($part === '' || ! str_contains($part, '=')) {
                continue;
            }
            [$name, $value] = explode('=', $part, 2);
            $cookies[trim($name)] = urldecode(trim($value));
        }

        return $cookies;
    }

    /**
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function packSymfonyResponse(SymfonyResponse $response, string $bufferedOutput = ''): array
    {
        $headers = [];

        foreach ($response->headers->allPreserveCaseWithoutCookies() as $name => $values) {
            $headers[$name] = implode(', ', $values);
        }

        // Multiple Set-Cookie values cannot be comma-joined: Expires= dates
        // contain commas. Use LF so rearm-server can emit separate headers.
        $setCookies = [];
        foreach ($response->headers->getCookies() as $cookie) {
            $setCookies[] = (string) $cookie;
        }
        if ($setCookies !== []) {
            $headers['Set-Cookie'] = implode("\n", $setCookies);
        }

        $body = $response->getContent();
        if ($body === false) {
            ob_start();
            $response->sendContent();
            $body = ob_get_clean() ?: '';
        }

        if ($bufferedOutput !== '') {
            $body = $bufferedOutput.$body;
        }

        return [
            'status' => $response->getStatusCode(),
            'headers' => $headers,
            'body' => (string) $body,
        ];
    }

    private function unlinkSocket(): void
    {
        if (is_file($this->socketPath) || is_link($this->socketPath)) {
            @unlink($this->socketPath);
        }
    }
}
