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
use Rearm\Octane\Timing\LaravelExecutionTimer;
use Rearm\Octane\Timing\OctaneLifecycleProfiler;
use Rearm\Octane\Timing\ProfilingHttpKernel;
use Rearm\Octane\Timing\TerminateOptimizingKernel;
use Rearm\Octane\TimingApplicationGateway;
use RuntimeException;
use Symfony\Component\HttpFoundation\Request as SymfonyRequest;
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
     * Reverse index: child pid → current pending op_id (PID reuse safe lookup).
     *
     * @var array<int, string>
     */
    private array $pendingPidIndex = [];

    /**
     * Identity pin: pending op must not be waitpid'd until Rust confirms pidfd
     * (`fork-pin`) or Abort intentionally reaps. Prevents PID reuse before open.
     *
     * @var array<string, bool>
     */
    private array $pendingIdentityPinned = [];

    /**
     * Pending children already waitpid'd by us (op_id → true).
     * Only set after waitpid returned this exact PID — never on EINTR/ECHILD alone.
     *
     * @var array<string, bool>
     */
    private array $pendingAlreadyReaped = [];

    /**
     * Committed warm workers still parented by the donor (pid → true).
     * Target-specific waitpid works even while another op is identity-pinned.
     *
     * @var array<int, true>
     */
    private array $committedChildPids = [];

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

    /** True when pcntl_sigprocmask can block/restore SIGCHLD (probed at donor boot). */
    private bool $sigmaskCapable = false;

    /** After mask restore failure / fatal reaper error — no new FORK until restart. */
    private bool $donorDegraded = false;

    /**
     * Separate from {@see $sigmaskCapable}: recovery (PIN/Abort) may still block SIGCHLD
     * even when new FORK admission is closed.
     */
    private bool $admitNewForks = true;

    /** SIGCHLD delivered; reaper runs only from the event loop (not the async callback). */
    private bool $reapNeeded = false;

    /** Non-reentrant reaper guard. */
    private bool $reaping = false;

    /** Monotonic last forced reaper sweep (ns) for idle children without a new signal. */
    private int $lastReaperSweepNs = 0;

    /**
     * PIDs whose waitpid returned no_child/error — never target-wait/kill again.
     *
     * @var array<int, true>
     */
    private array $identityLostPids = [];

    /**
     * Pending ops with identity-lost PIDs (op_id → true). Not terminal proof.
     *
     * @var array<string, true>
     */
    private array $identityLostOps = [];

    /** Absolute frame deadline for donor control reads (ns). */
    private const DONOR_FRAME_DEADLINE_NS = 30_000_000_000;

    /** Last msgpack decode duration (µs) when REARM_IPC_TIMING is on. */
    private int $lastDecodeUs = 0;

    /** @var array{server: int, cookies: int, create: int} */
    private array $lastHydrateDetailUs = ['server' => 0, 'cookies' => 0, 'create' => 0];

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
     * Path-stage instrumentation level (REARM_IPC_TIMING).
     * 0 = off (competitive benches), 1 = aggregate IPC/PHP stages,
     * 2 = + Octane listener detail (optionally sampled).
     */
    private static function pathTimingLevel(): int
    {
        static $level = null;
        if ($level === null) {
            $v = getenv('REARM_IPC_TIMING');
            if (! is_string($v) || $v === '') {
                $level = 0;
            } elseif ($v === '2' || strtolower($v) === 'detail') {
                $level = 2;
            } elseif (in_array(strtolower($v), ['1', 'true', 'yes', 'on'], true)) {
                $level = 1;
            } else {
                $level = 0;
            }
        }

        return $level;
    }

    private static function pathTimingEnabled(): bool
    {
        return self::pathTimingLevel() >= 1;
    }

    /** Level-2 listener profiling for this request (respects sample pct). */
    private static function pathTimingDetailThisRequest(): bool
    {
        if (self::pathTimingLevel() < 2) {
            return false;
        }
        $pct = getenv('REARM_IPC_TIMING_SAMPLE_PCT');
        $pct = is_string($pct) && $pct !== '' ? (int) $pct : 100;
        if ($pct >= 100) {
            return true;
        }
        if ($pct <= 0) {
            return false;
        }

        return random_int(1, 100) <= $pct;
    }

    private function terminateFastpathEnabled(Application $sandbox): bool
    {
        $v = getenv('REARM_OCTANE_TERMINATE_FASTPATH');
        if (is_string($v) && $v !== '') {
            return filter_var($v, FILTER_VALIDATE_BOOLEAN);
        }

        try {
            return filter_var(
                $sandbox['config']->get('octane.rearm.terminate_fastpath', true),
                FILTER_VALIDATE_BOOLEAN,
            );
        } catch (Throwable) {
            return true;
        }
    }

    /** @param  array<string, int>  $usByKey  decode/hydrate/octane/laravel/resp/cleanup in µs */
    private static function attachPathTimingHeader(array &$response, array $usByKey): void
    {
        $parts = [];
        foreach ($usByKey as $key => $us) {
            $parts[] = $key.'='.$us;
        }
        $response['headers']['x-rearm-path-us'] = implode(';', $parts);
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
     * @param  callable(array): array{status: int, headers: array<string, string>, body: string}  $handle
     */
    public function runWithHandler(callable $handler): int
    {
        $this->requestHandler = $handler;
        // Echo/donor paths skip bootApplication — still need SIGCHLD reaping.
        if ($this->isDonorProcess()) {
            $this->installChildReaper();
        }
        $server = $this->listen();

        $isDonor = $this->isDonorProcess();
        try {
            while (! $this->shouldStop) {
                // Donor: bounded accept so idle reaper runs. Workers: blocking accept.
                $connection = @stream_socket_accept($server, $isDonor ? 0.2 : -1);
                if ($isDonor) {
                    $this->drainReaper();
                }
                if ($connection === false) {
                    continue;
                }

                if ($isDonor) {
                    // Nonblocking is required so select/deadline framing cannot hang the reaper.
                    if (! @stream_set_blocking($connection, false)) {
                        fwrite(STDERR, "[rearm-worker] donor stream_set_blocking(false) failed\n");
                        fclose($connection);
                        $this->drainReaper();

                        continue;
                    }
                } else {
                    stream_set_blocking($connection, true);
                }
                stream_set_timeout($connection, PHP_INT_MAX);
                stream_set_write_buffer($connection, 0);

                try {
                    if ($isDonor) {
                        $this->serveDonorConnection($connection, $server, $handler);
                    } else {
                        $this->serveConnection($connection, $server, $handler);
                    }
                } finally {
                    if (is_resource($connection)) {
                        fclose($connection);
                    }
                    if ($isDonor) {
                        $this->drainReaper();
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

        if (self::pathTimingEnabled()) {
            LaravelExecutionTimer::bootstrap($app);
        }
    }

    /**
     * Donor is the real parent of pcntl_fork children — reap them here.
     * Rust must not waitpid those PIDs (ECHILD even while the child is alive).
     *
     * Identity-pinned pending children are never waitpid'd until fork-pin/Abort
     * releases the pin (Variant B: hold zombie so PID cannot be reused).
     */
    private function installChildReaper(): void
    {
        if (! function_exists('pcntl_async_signals') || ! function_exists('pcntl_signal')) {
            return;
        }

        $this->sigmaskCapable = $this->probeSigmaskCapability();
        if (! $this->sigmaskCapable) {
            fwrite(STDERR, "[rearm-worker] donor SIGCHLD pin unavailable; warm fork will fail closed\n");
        }

        pcntl_async_signals(true);
        $self = $this;
        // Callback only wakes the event-loop reaper — no waitpid/bookkeeping here.
        pcntl_signal(SIGCHLD, static function () use ($self): void {
            $self->reapNeeded = true;
        });
    }

    private function probeSigmaskCapability(): bool
    {
        if (! function_exists('pcntl_sigprocmask')) {
            return false;
        }
        $old = [];
        if (! @pcntl_sigprocmask(SIG_BLOCK, [SIGCHLD], $old)) {
            return false;
        }
        // Restore exact previous mask (do not unconditional UNBLOCK).
        if (! @pcntl_sigprocmask(SIG_SETMASK, $old)) {
            return false;
        }

        return true;
    }

    /**
     * Block SIGCHLD; return previous mask for {@see restoreSigmask}.
     *
     * @return list<int>|null
     */
    private function blockSigchld(): ?array
    {
        if (! $this->sigmaskCapable || ! function_exists('pcntl_sigprocmask')) {
            return null;
        }
        $old = [];
        if (! @pcntl_sigprocmask(SIG_BLOCK, [SIGCHLD], $old)) {
            return null;
        }

        return $old;
    }

    /**
     * @param  list<int>|null  $oldMask
     */
    private function restoreSigmask(?array $oldMask): bool
    {
        if ($oldMask === null || ! function_exists('pcntl_sigprocmask')) {
            return false;
        }
        if (! @pcntl_sigprocmask(SIG_SETMASK, $oldMask)) {
            $this->markDonorDegraded('SIG_SETMASK restore failed');

            return false;
        }

        return true;
    }

    private function hasPinnedPending(): bool
    {
        foreach ($this->pendingIdentityPinned as $pinned) {
            if ($pinned) {
                return true;
            }
        }

        return false;
    }

    private function clearPendingOp(string $opId): void
    {
        $pid = $this->pendingForks[$opId] ?? null;
        unset(
            $this->pendingForks[$opId],
            $this->pendingAlreadyReaped[$opId],
            $this->pendingIdentityPinned[$opId],
            $this->identityLostOps[$opId],
        );
        if (is_int($pid) && ($this->pendingPidIndex[$pid] ?? null) === $opId) {
            unset($this->pendingPidIndex[$pid]);
        }
    }

    /**
     * Nonblocking waitpid for one PID.
     *
     * @return 'reaped'|'alive'|'interrupted'|'no_child'|'error'
     */
    private function tryWaitPid(int $pid): string
    {
        if (! function_exists('pcntl_waitpid') || $pid <= 0) {
            return 'error';
        }
        $status = 0;
        $waited = @pcntl_waitpid($pid, $status, WNOHANG);
        if ($waited === $pid) {
            return 'reaped';
        }
        if ($waited === 0) {
            return 'alive';
        }

        $errno = function_exists('pcntl_get_last_error') ? pcntl_get_last_error() : 0;
        // Linux: EINTR=4, ECHILD=10. Never invent terminal proof from -1 alone.
        if ($errno === 4) {
            return 'interrupted';
        }
        if ($errno === 10) {
            return 'no_child';
        }

        return 'error';
    }

    /**
     * Under blocked SIGCHLD: clear dead ledger rows before fork so a recycled PID
     * cannot be mis-attributed after the new child exists.
     */
    private function reconcilePidLedgerBeforeFork(): void
    {
        $pids = [];
        foreach ($this->pendingPidIndex as $pid => $_op) {
            $pids[(int) $pid] = true;
        }
        foreach ($this->committedChildPids as $pid => $_v) {
            $pids[(int) $pid] = true;
        }
        foreach (array_keys($pids) as $pid) {
            if ($pid <= 0) {
                continue;
            }
            $opId = $this->pendingPidIndex[$pid] ?? null;
            $wait = $this->tryWaitPid($pid);
            if ($wait === 'alive') {
                continue;
            }
            if ($wait === 'reaped') {
                if (is_string($opId)) {
                    $this->markPendingReaped($opId, $pid);
                }
                unset($this->committedChildPids[$pid]);

                continue;
            }
            if ($wait === 'interrupted') {
                // Do not invent terminal proof; leave row for a later reconcile.
                continue;
            }
            // no_child / error: fail closed — identity-lost, no reaped claim.
            if (is_string($opId)) {
                $this->markIdentityLost($opId, $pid);
            }
            unset($this->committedChildPids[$pid]);
            if (($this->pendingPidIndex[$pid] ?? null) === $opId) {
                unset($this->pendingPidIndex[$pid]);
            }
        }
    }

    private function hasKnownChildren(): bool
    {
        foreach ($this->pendingForks as $opId => $pid) {
            if (empty($this->identityLostOps[$opId]) && empty($this->identityLostPids[$pid])) {
                return true;
            }
        }

        return $this->committedChildPids !== [];
    }

    private function markIdentityLost(string $opId, int $pid): void
    {
        $this->identityLostOps[$opId] = true;
        $this->identityLostPids[$pid] = true;
        if (($this->pendingPidIndex[$pid] ?? null) === $opId) {
            unset($this->pendingPidIndex[$pid]);
        }
        unset($this->committedChildPids[$pid]);
        fwrite(STDERR, "[rearm-worker] donor identity-lost op={$opId} pid={$pid}\n");
    }

    /**
     * Drain deferred SIGCHLD work from the accept/request loop (single owner).
     * Also periodically scans known children so idle donors reap without a new RPC.
     */
    private function drainReaper(): void
    {
        if ($this->reaping || ! function_exists('pcntl_waitpid')) {
            return;
        }
        $now = hrtime(true);
        $periodic = $this->hasKnownChildren()
            && ($this->lastReaperSweepNs === 0 || ($now - $this->lastReaperSweepNs) >= 200_000_000);

        if (! $this->reapNeeded && ! $periodic) {
            return;
        }

        $this->reaping = true;
        try {
            $guard = 0;
            // Always perform at least one sweep when flagged or due periodically.
            $need = true;
            while ($need && $guard < 64) {
                $this->reapNeeded = false;
                $sawInterrupted = $this->reapDonorChildren();
                $this->lastReaperSweepNs = hrtime(true);
                if ($sawInterrupted) {
                    // EINTR: re-arm immediately; do not wait for another SIGCHLD.
                    $this->reapNeeded = true;
                }
                $need = $this->reapNeeded;
                $guard++;
            }
        } finally {
            $this->reaping = false;
        }
    }

    private function markDonorDegraded(string $reason): void
    {
        $this->donorDegraded = true;
        $this->admitNewForks = false;
        // Keep sigmaskCapable for recovery PIN/Abort critical sections.
        fwrite(STDERR, "[rearm-worker] donor degraded (no new forks): {$reason}\n");
    }

    /**
     * Record a confirmed waitpid success for a pending op; drop reverse index immediately.
     */
    private function markPendingReaped(string $opId, int $pid): void
    {
        $this->pendingAlreadyReaped[$opId] = true;
        if (($this->pendingPidIndex[$pid] ?? null) === $opId) {
            unset($this->pendingPidIndex[$pid]);
        }
        fwrite(STDERR, "[rearm-worker] donor reaped pending op={$opId} pid={$pid}\n");
    }

    /**
     * Target-specific reap for every non-pinned child (pending + committed).
     * Safe while other ops remain identity-pinned (never waitpid(-1) then).
     *
     * @return bool true if any waitpid returned interrupted (EINTR)
     */
    private function reapUnpinnedChildren(): bool
    {
        if (! function_exists('pcntl_waitpid')) {
            return false;
        }

        $interrupted = false;
        foreach ($this->pendingForks as $opId => $pid) {
            if (! empty($this->pendingIdentityPinned[$opId])) {
                continue;
            }
            if (! empty($this->pendingAlreadyReaped[$opId]) || ! empty($this->identityLostOps[$opId])) {
                continue;
            }
            if (! is_int($pid) || ! empty($this->identityLostPids[$pid])) {
                continue;
            }
            // Reverse index must still own this PID before targeted wait.
            if (($this->pendingPidIndex[$pid] ?? null) !== $opId) {
                $this->markIdentityLost($opId, $pid);
                continue;
            }
            $wait = $this->tryWaitPid($pid);
            if ($wait === 'reaped') {
                $this->markPendingReaped($opId, $pid);
            } elseif ($wait === 'interrupted') {
                $interrupted = true;
            } elseif ($wait === 'no_child' || $wait === 'error') {
                $this->markIdentityLost($opId, $pid);
            }
        }

        foreach (array_keys($this->committedChildPids) as $pid) {
            if (! empty($this->identityLostPids[$pid])) {
                unset($this->committedChildPids[$pid]);
                continue;
            }
            // Never sweep a PID that is currently pinned for another op.
            $pinOp = $this->pendingPidIndex[$pid] ?? null;
            if (is_string($pinOp) && ! empty($this->pendingIdentityPinned[$pinOp])) {
                continue;
            }
            $wait = $this->tryWaitPid($pid);
            if ($wait === 'reaped') {
                unset($this->committedChildPids[$pid]);
                fwrite(STDERR, "[rearm-worker] donor reaped committed child pid={$pid}\n");
            } elseif ($wait === 'interrupted') {
                $interrupted = true;
            } elseif ($wait === 'no_child' || $wait === 'error') {
                unset($this->committedChildPids[$pid]);
                $this->identityLostPids[$pid] = true;
                fwrite(STDERR, "[rearm-worker] donor committed identity-lost pid={$pid}\n");
            }
        }

        return $interrupted;
    }

    /**
     * Full sweep: unpinned targets always; waitpid(-1) only when no pins remain.
     *
     * @return bool true if EINTR observed (caller should re-arm reapNeeded)
     */
    private function reapDonorChildren(): bool
    {
        if (! function_exists('pcntl_waitpid')) {
            return false;
        }

        // Always keep committed / unpinned pending drained — a hung pin must not
        // leave other workers as zombies.
        $interrupted = $this->reapUnpinnedChildren();

        if ($this->hasPinnedPending()) {
            return $interrupted;
        }

        while (true) {
            $status = 0;
            $pid = @pcntl_waitpid(-1, $status, WNOHANG);
            if ($pid === 0) {
                break;
            }
            if ($pid === -1) {
                $errno = function_exists('pcntl_get_last_error') ? pcntl_get_last_error() : 0;
                if ($errno === 4) {
                    $interrupted = true;
                }
                break;
            }
            $opId = $this->pendingPidIndex[$pid] ?? null;
            if (is_string($opId) && isset($this->pendingForks[$opId]) && empty($this->pendingIdentityPinned[$opId])) {
                $this->markPendingReaped($opId, $pid);
            } else {
                unset($this->committedChildPids[$pid]);
                fwrite(STDERR, "[rearm-worker] donor reaped committed/other child pid={$pid}\n");
            }
        }

        return $interrupted;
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
     * @param  resource  $serve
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
     * @param  resource  $serve
     * @param  callable(array): array{status: int, headers: array<string, string>, body: string}  $handle
     */
    /**
     * Regular HTTP worker path: efficient blocking framing (no select/reaper ticks).
     *
     * @param  resource  $connection
     * @param  resource  $serve
     * @param  callable(array): array{status: int, headers: array<string, string>, body: string}  $handle
     */
    private function serveConnection($connection, $server, callable $handler): void
    {
        while (! $this->shouldStop) {
            try {
                $payload = $this->protocol->readFrame($connection);
            } catch (Throwable) {
                break;
            }

            $response = $this->dispatchRequest($payload, $server, $connection, $handler);
            if ($response === null) {
                // Forked child took over.
                return;
            }

            try {
                $this->protocol->writeFrame($connection, $this->protocol->encodeResponse($response));
            } catch (Throwable $e) {
                fwrite(STDERR, '[rearm-worker] write failed: '.$e->getMessage()."\n");
                break;
            }
        }
    }

    /**
     * Donor control path: incremental framing with absolute deadline + reaper ticks.
     *
     * @param  resource  $connection
     * @param  resource  $serve
     * @param  callable(array): array{status: int, headers: array<string, string>, body: string}  $handle
     */
    private function serveDonorConnection($connection, $server, callable $handler): void
    {
        while (! $this->shouldStop) {
            $this->drainReaper();
            $deadline = hrtime(true) + self::DONOR_FRAME_DEADLINE_NS;
            try {
                $payload = $this->protocol->readFrameUntil(
                    $connection,
                    $deadline,
                    200_000,
                    fn () => $this->drainReaper(),
                );
            } catch (Throwable $e) {
                fwrite(STDERR, '[rearm-worker] donor frame error: '.$e->getMessage()."\n");
                $this->drainReaper();
                break;
            }
            if ($payload === null) {
                // Idle select tick — continue multiplexing.
                continue;
            }

            $this->drainReaper();
            try {
                $response = $this->dispatchDonorRequest($payload, $server, $connection);
            } catch (Throwable $e) {
                fwrite(STDERR, '[rearm-worker] donor dispatch error: '.$e->getMessage()."\n");
                $this->drainReaper();
                break;
            }
            if ($response === null) {
                return;
            }

            try {
                $writeDeadline = hrtime(true) + self::DONOR_FRAME_DEADLINE_NS;
                $this->protocol->writeFrameUntil(
                    $connection,
                    $this->protocol->encodeResponse($response),
                    $writeDeadline,
                    fn () => $this->drainReaper(),
                );
            } catch (Throwable $e) {
                fwrite(STDERR, '[rearm-worker] donor write failed: '.$e->getMessage()."\n");
                $this->drainReaper();
                break;
            }
            $this->drainReaper();
        }
    }

    /**
     * Donor control plane only — never run the app handler on the shared donor loop.
     *
     * @param  resource  $serve
     * @param  resource  $connection
     * @return array{status: int, headers: array<string, string>, body: string}|null
     */
    private function dispatchDonorRequest(string $payload, $server, $connection): ?array
    {
        if ($payload === '') {
            return [
                'status' => 400,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode(['ok' => false, 'error' => 'empty frame'], JSON_THROW_ON_ERROR),
            ];
        }
        $request = $this->protocol->decodeRequest($payload);
        $control = $request['control'] ?? null;
        if (! is_string($control) || $control === '') {
            return [
                'status' => 400,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode(['ok' => false, 'error' => 'donor requires control action'], JSON_THROW_ON_ERROR),
            ];
        }

        $allowed = [
            'shutdown', 'hello', 'fork', 'fork-pin', 'fork-abort',
            'fork-ack', 'fork-status', 'fork-forget',
        ];
        if (! in_array($control, $allowed, true)) {
            return [
                'status' => 400,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode(['ok' => false, 'error' => "unknown donor control: {$control}"], JSON_THROW_ON_ERROR),
            ];
        }

        return $this->dispatchDecodedRequest($request, $server, $connection, static fn () => [
            'status' => 404,
            'headers' => ['content-type' => 'text/plain'],
            'body' => 'no handler',
        ]);
    }

    /**
     * @param  resource  $serve
     * @param  resource  $connection
     * @param  callable(array): array{status: int, headers: array<string, string>, body: string}  $handle
     * @return array{status: int, headers: array<string, string>, body: string}|null
     */
    private function dispatchRequest(string $payload, $server, $connection, callable $handler): ?array
    {
        if (self::pathTimingEnabled()) {
            $t0 = hrtime(true);
            $request = $this->protocol->decodeRequest($payload);
            $this->lastDecodeUs = (int) ((hrtime(true) - $t0) / 1000);
        } else {
            $this->lastDecodeUs = 0;
            $request = $this->protocol->decodeRequest($payload);
        }

        return $this->dispatchDecodedRequest($request, $server, $connection, $handler);
    }

    /**
     * @param  array<string, mixed>  $request
     * @param  resource  $serve
     * @param  resource  $connection
     * @param  callable(array): array{status: int, headers: array<string, string>, body: string}  $handle
     * @return array{status: int, headers: array<string, string>, body: string}|null
     */
    private function dispatchDecodedRequest(array $request, $server, $connection, callable $handler): ?array
    {
        $control = $request['control'] ?? null;
        $shutdown = $control === 'shutdown';

        if ($shutdown && ($request['method'] ?? '') === '' && ($request['uri'] ?? '') === '') {
            $this->shouldStop = true;

            return [
                'status' => 200,
                'headers' => ['content-type' => 'text/plain'],
                'body' => 'bye',
            ];
        }

        if ($control === 'hello') {
            $response = $this->handleHelloControl();
        } elseif ($control === 'fork') {
            $forked = $this->handleForkControl($request, $server, $connection);
            if ($forked === null) {
                exit(0);
            }
            $response = $forked;
        } elseif ($control === 'fork-pin') {
            $response = $this->handleForkPinControl($request);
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

        if ($shutdown) {
            $this->shouldStop = true;
        }

        return $response;
    }

    /**
     * Donor/control path: fork a warm child listening on a new UDS.
     *
     * @param  array{headers?: array<string, string>}  $request
     * @param  resource  $serve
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
                    'identity_pinned' => ! empty($this->pendingIdentityPinned[$opId]),
                    'reaped' => ! empty($this->pendingAlreadyReaped[$opId]),
                    'replay' => true,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if (count($this->forkTombstones) >= self::FORK_TOMBSTONE_LIMIT) {
            $this->gcConfirmedTombstones();
            if (count($this->forkTombstones) >= self::FORK_TOMBSTONE_LIMIT) {
                // No side effect yet — definite NeverCreated (do not quarantine as Unknown).
                return [
                    'status' => 200,
                    'headers' => ['content-type' => 'application/json'],
                    'body' => json_encode([
                        'ok' => true,
                        'operation_id' => $opId,
                        'outcome' => 'never_created',
                        'epoch' => $this->donorEpoch,
                        'reaped' => true,
                        'error' => 'fork tombstone capacity exhausted',
                    ], JSON_THROW_ON_ERROR),
                ];
            }
        }

        // Identity-lost ledger: refuse new FORK until donor restart reconciles ownership.
        if ($this->identityLostOps !== [] || $this->identityLostPids !== []) {
            $this->markDonorDegraded('identity-lost child ledger; refusing new forks');
        }

        // Degraded / closed admission: never create new children (recovery still allowed).
        if (! $this->admitNewForks || $this->donorDegraded || ! $this->sigmaskCapable) {
            $this->rememberForkTombstone($opId, 'never_created', null, true);

            return [
                'status' => 200,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => true,
                    'error' => (! $this->admitNewForks || $this->donorDegraded)
                        ? 'donor degraded; refusing fork'
                        : 'pcntl_sigprocmask unavailable; refusing fork',
                    'operation_id' => $opId,
                    'outcome' => 'never_created',
                    'epoch' => $this->donorEpoch,
                    'reaped' => true,
                    'degraded' => $this->donorDegraded,
                    'admit_forks' => false,
                ], JSON_THROW_ON_ERROR),
            ];
        }
        $oldMask = $this->blockSigchld();
        if ($oldMask === null) {
            $this->rememberForkTombstone($opId, 'never_created', null, true);

            return [
                'status' => 200,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => true,
                    'error' => 'pcntl_sigprocmask failed; refusing fork',
                    'operation_id' => $opId,
                    'outcome' => 'never_created',
                    'epoch' => $this->donorEpoch,
                    'reaped' => true,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        // Snapshot donor UDS FDs before fork — child must drop them (listen race).
        $donorSockPath = $this->socketPath;
        $inheritedFds = $this->unixSocketFdsForPath($donorSockPath);

        // Under SIGCHLD block: reap/clear stale ledger BEFORE fork so a recycled PID
        // cannot be waitpid'd as "proof" for a prior op after the new child exists.
        $this->reconcilePidLedgerBeforeFork();

        $pid = pcntl_fork();
        if ($pid === -1) {
            $this->restoreSigmask($oldMask);
            $this->rememberForkTombstone($opId, 'never_created', null, true);

            return [
                'status' => 200,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => true,
                    'error' => 'pcntl_fork failed',
                    'operation_id' => $opId,
                    'outcome' => 'never_created',
                    'epoch' => $this->donorEpoch,
                    'reaped' => true,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if ($pid === 0) {
            // Child: set a known mask (unblock SIGCHLD) — do not inherit donor block forever.
            if (function_exists('pcntl_sigprocmask')) {
                @pcntl_sigprocmask(SIG_UNBLOCK, [SIGCHLD]);
            }
            // Drop donor reaper metadata — worker must not act as donor reaper.
            $this->pendingForks = [];
            $this->pendingPidIndex = [];
            $this->pendingIdentityPinned = [];
            $this->pendingAlreadyReaped = [];
            $this->committedChildPids = [];
            $this->identityLostPids = [];
            $this->identityLostOps = [];
            $this->forkTombstones = [];
            $this->reapNeeded = false;
            $this->reaping = false;
            $this->admitNewForks = false;
            $this->donorDegraded = false;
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

        // After fork the returned PID is the NEW child. Never waitpid+attribute that
        // result to a stale ledger op (would invent terminal proof for the wrong op).
        if (isset($this->pendingPidIndex[$pid]) || isset($this->committedChildPids[$pid])) {
            $staleOp = $this->pendingPidIndex[$pid] ?? null;
            $this->markDonorDegraded('fork pid still in ledger after pre-fork reconcile');
            if (is_string($staleOp)) {
                // Fail closed: identity-lost without claiming reaped for the old op.
                $this->markIdentityLost($staleOp, $pid);
            }
            unset($this->committedChildPids[$pid]);
            // Register NEW child ownership under current op before kill/wait.
            $this->pendingForks[$opId] = $pid;
            $this->pendingPidIndex[$pid] = $opId;
            $this->pendingIdentityPinned[$opId] = true;

            if (function_exists('posix_kill')) {
                @posix_kill($pid, SIGKILL);
            }
            // Bounded wait for THIS op's child only — EINTR retry; never NeverCreated after successful fork.
            $deadline = hrtime(true) + 500_000_000; // 500ms monotonic
            $wait = 'error';
            do {
                $wait = $this->tryWaitPid($pid);
                if ($wait === 'reaped') {
                    break;
                }
                if ($wait === 'interrupted') {
                    usleep(1000);

                    continue;
                }
                if ($wait === 'alive') {
                    usleep(2000);

                    continue;
                }
                // no_child / error: without independent reaper contract ≠ reaped proof.
                break;
            } while (hrtime(true) < $deadline);

            $reapedNew = ($wait === 'reaped');
            if ($reapedNew) {
                $this->markPendingReaped($opId, $pid);
                $this->rememberForkTombstone($opId, 'aborted_reaped', $pid, true);
                $outcome = 'aborted_reaped';
            } else {
                // Non-terminal: keep pending+index+pin so Abort/STATUS can finish.
                // Do NOT tombstone Unknown — would shadow late reap / block progression.
                $outcome = 'unknown';
            }
            if (! $this->restoreSigmask($oldMask)) {
                $this->markDonorDegraded('mask restore failed after ledger-collision fork');
            }
            fwrite(STDERR, "[rearm-worker] donor fork ledger-invariant op={$opId} pid={$pid} wait={$wait}\n");

            return [
                'status' => 200,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'error' => 'fork pid collided with donor child ledger after pre-fork reconcile',
                    'operation_id' => $opId,
                    'outcome' => $outcome,
                    'epoch' => $this->donorEpoch,
                    'pid' => $pid,
                    'reaped' => $reapedNew,
                    'degraded' => true,
                    'admit_forks' => false,
                    'identity_pinned' => false,
                ], JSON_THROW_ON_ERROR),
            ];
        }
        // Recycled PID after prior identity-lost: clear lost mark and adopt as new child.
        if (! empty($this->identityLostPids[$pid])
            && ! isset($this->pendingPidIndex[$pid])
            && ! isset($this->committedChildPids[$pid])
        ) {
            unset($this->identityLostPids[$pid]);
        }

        // Parent: register pending + identity pin BEFORE restoring SIGCHLD.
        $this->pendingForks[$opId] = $pid;
        $this->pendingPidIndex[$pid] = $opId;
        $this->pendingIdentityPinned[$opId] = true;
        if (! $this->restoreSigmask($oldMask)) {
            // Child exists and is pinned, but mask is unknown — degrade; Rust must Abort.
            $this->markDonorDegraded('mask restore failed after fork');
        }
        fwrite(STDERR, "[rearm-worker] donor forked child pid={$pid} sock={$sock} op={$opId} identity_pinned=1\n");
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
                'identity_pinned' => true,
            ], JSON_THROW_ON_ERROR),
        ];
    }

    /**
     * Negotiate protocol/epoch before any FORK.
     *
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleHelloControl(): array
    {
        $pinReady = $this->sigmaskCapable
            && function_exists('pcntl_fork')
            && function_exists('pcntl_waitpid')
            && function_exists('posix_kill');

        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode([
                'ok' => true,
                'outcome' => 'hello',
                'epoch' => $this->donorEpoch,
                'protocol_version' => 1,
                'identity_pin' => $pinReady,
                'sigmask' => $this->sigmaskCapable,
                'admit_forks' => $this->admitNewForks && ! $this->donorDegraded && $pinReady
                    && $this->identityLostOps === [] && $this->identityLostPids === [],
                'degraded' => $this->donorDegraded || $this->identityLostOps !== [] || $this->identityLostPids !== [],
                'degraded_reason' => $this->donorDegraded
                    ? 'donor_degraded'
                    : (($this->identityLostOps !== [] || $this->identityLostPids !== [])
                        ? 'identity_lost'
                        : null),
            ], JSON_THROW_ON_ERROR),
        ];
    }

    /**
     * Rust confirms pidfd acquisition — release identity pin (may now reap on exit).
     *
     * @param  array{headers?: array<string, string>}  $request
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleForkPinControl(array $request): array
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
                'status' => 409,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => $tomb['outcome'],
                    'epoch' => $tomb['epoch'],
                    'pid' => $tomb['pid'],
                    'reaped' => $tomb['reaped'],
                    'tombstone' => true,
                    'error' => 'operation already terminal',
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
                    'error' => 'no pending fork for pin',
                ], JSON_THROW_ON_ERROR),
            ];
        }

        $pid = $this->pendingForks[$opId];
        // Block BEFORE unpin so deferred SIGCHLD cannot free the PID mid-window.
        $oldMask = $this->blockSigchld();
        if ($oldMask === null) {
            return [
                'status' => 500,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                    'pid' => $pid,
                    'identity_pinned' => ! empty($this->pendingIdentityPinned[$opId]),
                    'error' => 'sigprocmask block failed; pin not released',
                ], JSON_THROW_ON_ERROR),
            ];
        }

        $reaped = ! empty($this->pendingAlreadyReaped[$opId]);
        try {
            unset($this->pendingIdentityPinned[$opId]);
            if (! $reaped && is_int($pid) && $pid > 0) {
                // Always attempt this child's waitpid after pin release (zombie may
                // already exist from a delivered SIGCHLD that skipped pinned PIDs).
                if ($this->tryWaitPid($pid) === 'reaped') {
                    $this->markPendingReaped($opId, $pid);
                    $reaped = true;
                }
            }
            // Drain committed / other unpinned children without waiting for a new SIGCHLD.
            $this->reapUnpinnedChildren();
            if (! $this->hasPinnedPending()) {
                $this->reapDonorChildren();
            }
        } finally {
            if (! $this->restoreSigmask($oldMask)) {
                $this->markDonorDegraded('mask restore failed after pin');
            }
        }

        if ($this->donorDegraded) {
            return [
                'status' => 500,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                    'pid' => $pid,
                    'identity_pinned' => false,
                    'reaped' => $reaped,
                    'error' => 'donor degraded after pin; mask restore failed',
                ], JSON_THROW_ON_ERROR),
            ];
        }

        fwrite(STDERR, "[rearm-worker] donor pin-release op={$opId} pid={$pid} reaped=".($reaped ? '1' : '0')."\n");

        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode([
                'ok' => true,
                'operation_id' => $opId,
                'outcome' => 'pending',
                'epoch' => $this->donorEpoch,
                'pid' => $pid,
                'identity_pinned' => false,
                'reaped' => $reaped,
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

        if (! empty($this->identityLostOps[$opId]) || (is_int($pid) && ! empty($this->identityLostPids[$pid]))) {
            return [
                'status' => 409,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                    'aborted' => false,
                    'pid' => $pid,
                    'killed' => false,
                    'reaped' => false,
                    'error' => 'identity-lost; refusing kill',
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if (! is_int($pid) || $pid <= 0) {
            $this->clearPendingOp($opId);
            $this->rememberForkTombstone($opId, 'never_created', null, true);
            $outcome = 'never_created';
            $reaped = true;
        } elseif (! function_exists('posix_kill') || ! function_exists('pcntl_waitpid')) {
            $outcome = 'unknown';
            fwrite(STDERR, "[rearm-worker] donor abort op={$opId} pid={$pid} missing posix/pcntl\n");
        } else {
            // Block FIRST — never kill/unpin without a held SIGCHLD critical section.
            $oldMask = $this->blockSigchld();
            if ($oldMask === null) {
                $outcome = 'unknown';
                fwrite(STDERR, "[rearm-worker] donor abort op={$opId} pid={$pid} sigprocmask block failed; refusing kill\n");
            } else {
                $identityLost = false;
                try {
                    unset($this->pendingIdentityPinned[$opId]);
                    if (! empty($this->pendingAlreadyReaped[$opId])) {
                        $reaped = true;
                        fwrite(STDERR, "[rearm-worker] donor abort op={$opId} pid={$pid} already-reaped\n");
                    } else {
                        // SIGKILL only after AliveChild proof. no_child/error → Unknown, no kill.
                        $deadline = hrtime(true) + 2_000_000_000; // 2s monotonic ns
                        while (hrtime(true) < $deadline) {
                            $wait = $this->tryWaitPid($pid);
                            if ($wait === 'reaped') {
                                $this->markPendingReaped($opId, $pid);
                                $reaped = true;
                                break;
                            }
                            if ($wait === 'alive') {
                                if (! $killed) {
                                    $killed = @posix_kill($pid, SIGKILL);
                                }
                                usleep(20_000);
                                continue;
                            }
                            if ($wait === 'interrupted') {
                                usleep(1_000);
                                continue;
                            }
                            // no_child / error: identity not ours to signal.
                            $identityLost = true;
                            $this->markIdentityLost($opId, $pid);
                            fwrite(STDERR, "[rearm-worker] donor abort op={$opId} pid={$pid} wait={$wait}; refusing kill\n");
                            break;
                        }
                    }
                    $this->reapUnpinnedChildren();
                    // Sweep may have reaped this op — sync local flag from the table.
                    if (! $reaped && ! empty($this->pendingAlreadyReaped[$opId])) {
                        $reaped = true;
                    }
                } finally {
                    if (! $this->restoreSigmask($oldMask)) {
                        $this->markDonorDegraded('mask restore failed after abort');
                    }
                }
                if ($reaped) {
                    $this->clearPendingOp($opId);
                    $this->rememberForkTombstone($opId, 'aborted_reaped', $pid, true);
                    $outcome = 'aborted_reaped';
                } elseif ($identityLost) {
                    $outcome = 'unknown';
                } else {
                    $outcome = 'pending';
                }
                fwrite(STDERR, "[rearm-worker] donor abort op={$opId} pid={$pid} killed=".($killed ? '1' : '0')." reaped=".($reaped ? '1' : '0')." outcome={$outcome}\n");
            }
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

        $pid = $this->pendingForks[$opId];
        $oldMask = $this->blockSigchld();
        if ($oldMask === null) {
            return [
                'status' => 500,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                    'pid' => $pid,
                    'error' => 'sigprocmask block failed; ACK not committed',
                ], JSON_THROW_ON_ERROR),
            ];
        }

        $commitResponse = null;
        $didCommit = false;
        try {
            // All identity checks under the same SIGCHLD critical section.
            if (! isset($this->pendingForks[$opId])) {
                $commitResponse = [
                    'status' => 404,
                    'headers' => ['content-type' => 'application/json'],
                    'body' => json_encode([
                        'ok' => false,
                        'operation_id' => $opId,
                        'outcome' => 'unknown',
                        'epoch' => $this->donorEpoch,
                        'error' => 'pending disappeared under ACK lock',
                    ], JSON_THROW_ON_ERROR),
                ];
            } elseif (! empty($this->pendingIdentityPinned[$opId])) {
                $commitResponse = [
                    'status' => 409,
                    'headers' => ['content-type' => 'application/json'],
                    'body' => json_encode([
                        'ok' => false,
                        'operation_id' => $opId,
                        'outcome' => 'pending',
                        'epoch' => $this->donorEpoch,
                        'identity_pinned' => true,
                        'error' => 'ACK refused while identity still pinned; send fork-pin first',
                        'pid' => $this->pendingForks[$opId],
                    ], JSON_THROW_ON_ERROR),
                ];
            } elseif (! empty($this->pendingAlreadyReaped[$opId])) {
                $commitResponse = [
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
            } else {
                $pid = $this->pendingForks[$opId];
                if (! is_int($pid) || $pid <= 0 || ($this->pendingPidIndex[$pid] ?? null) !== $opId) {
                    $commitResponse = [
                        'status' => 500,
                        'headers' => ['content-type' => 'application/json'],
                        'body' => json_encode([
                            'ok' => false,
                            'operation_id' => $opId,
                            'outcome' => 'unknown',
                            'epoch' => $this->donorEpoch,
                            'error' => 'ACK identity index mismatch',
                            'pid' => $pid,
                        ], JSON_THROW_ON_ERROR),
                    ];
                } else {
                    $alive = false;
                    $deadline = hrtime(true) + 200_000_000; // 200ms for EINTR retries
                    while (hrtime(true) < $deadline) {
                        $wait = $this->tryWaitPid($pid);
                        if ($wait === 'alive') {
                            $alive = true;
                            break;
                        }
                        if ($wait === 'reaped') {
                            $this->markPendingReaped($opId, $pid);
                            $commitResponse = [
                                'status' => 409,
                                'headers' => ['content-type' => 'application/json'],
                                'body' => json_encode([
                                    'ok' => false,
                                    'operation_id' => $opId,
                                    'outcome' => 'pending',
                                    'epoch' => $this->donorEpoch,
                                    'error' => 'pending child exited before ACK',
                                    'reaped' => true,
                                    'pid' => $pid,
                                ], JSON_THROW_ON_ERROR),
                            ];
                            break;
                        }
                        if ($wait === 'interrupted') {
                            usleep(1_000);
                            continue;
                        }
                        // no_child / error — do not invent AliveChild or commit.
                        $commitResponse = [
                            'status' => 409,
                            'headers' => ['content-type' => 'application/json'],
                            'body' => json_encode([
                                'ok' => false,
                                'operation_id' => $opId,
                                'outcome' => 'unknown',
                                'epoch' => $this->donorEpoch,
                                'error' => "ACK waitpid={$wait}; refusing commit",
                                'pid' => $pid,
                            ], JSON_THROW_ON_ERROR),
                        ];
                        break;
                    }
                    if ($alive && $commitResponse === null) {
                        $this->clearPendingOp($opId);
                        $this->committedChildPids[$pid] = true;
                        $this->rememberForkTombstone($opId, 'committed', $pid, false);
                        $didCommit = true;
                    } elseif ($commitResponse === null) {
                        $commitResponse = [
                            'status' => 409,
                            'headers' => ['content-type' => 'application/json'],
                            'body' => json_encode([
                                'ok' => false,
                                'operation_id' => $opId,
                                'outcome' => 'unknown',
                                'epoch' => $this->donorEpoch,
                                'error' => 'ACK could not prove AliveChild before deadline',
                                'pid' => $pid,
                            ], JSON_THROW_ON_ERROR),
                        ];
                    }
                }
            }
        } finally {
            if (! $this->restoreSigmask($oldMask)) {
                $this->markDonorDegraded('mask restore failed after ACK');
            }
        }

        if ($this->donorDegraded) {
            return [
                'status' => 500,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode([
                    'ok' => false,
                    'operation_id' => $opId,
                    'outcome' => 'unknown',
                    'epoch' => $this->donorEpoch,
                    'pid' => $pid,
                    'error' => 'donor degraded after ACK; mask restore failed',
                    'committed_local' => $didCommit,
                ], JSON_THROW_ON_ERROR),
            ];
        }

        if ($commitResponse !== null) {
            return $commitResponse;
        }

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
                'identity_pinned' => false,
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
                    'identity_pinned' => ! empty($this->pendingIdentityPinned[$opId]),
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
     * Drop cached DB/Redis handles without I/O. Calling disconnect() o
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
                    $handler = $this->requestHandle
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

        $timing = self::pathTimingEnabled();
        $hydrateUs = 0;
        if ($timing) {
            $t0 = hrtime(true);
            $request = $this->createRequest($frame);
            $hydrateUs = (int) ((hrtime(true) - $t0) / 1000);
        } else {
            $request = $this->createRequest($frame);
        }

        if (class_exists(ApplicationGateway::class) && class_exists(CurrentApplication::class)) {
            return $this->handleViaOctane($request, $timing, $hydrateUs);
        }

        return $this->handleViaApplication($request, $timing, $hydrateUs);
    }

    /**
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleViaOctane(Request $request, bool $timing = false, int $hydrateUs = 0): array
    {
        /** @var Application $app */
        $app = $this->app;

        $octaneUs = 0;
        $laravelUs = 0;
        $respUs = 0;
        $cleanupUs = 0;
        /** @var array{status: int, headers: array<string, string>, body: string}|null $packed */
        $packed = null;

        // Same sandbox model as Laravel\Octane\Worker — clone is required fo
        // request isolation; we keep the root app (and its PDO) intact.
        CurrentApplication::set($sandbox = clone $app);

        /** @var array<string, int> $laravelSpans */
        $laravelSpans = [];

        try {
            // JSON/API bench paths do not echo; skip ob_* unless something leaks.
            if ($timing) {
                $tOctane = hrtime(true);
                $laravelTimer = LaravelExecutionTimer::begin($sandbox);
                $gateway = new TimingApplicationGateway($app, $sandbox, $laravelTimer);
                $octaneUs = (int) ((hrtime(true) - $tOctane) / 1000);

                $tLaravel = hrtime(true);
                // P1.1b/c — wrap only under TIMING≥1 (not free on TIMING=0).
                $tResolve = hrtime(true);
                $innerKernel = $sandbox->make(\Illuminate\Contracts\Http\Kernel::class);
                if (! $innerKernel instanceof ProfilingHttpKernel) {
                    $wrapped = new ProfilingHttpKernel($innerKernel, $laravelTimer);
                    $sandbox->instance(\Illuminate\Contracts\Http\Kernel::class, $wrapped);
                    $sandbox->instance($innerKernel::class, $wrapped);
                }
                $laravelTimer->markKernelResolveUs((int) ((hrtime(true) - $tResolve) / 1000));
                $octaneProfiler = null;
                if (self::pathTimingDetailThisRequest()) {
                    $octaneProfiler = new OctaneLifecycleProfiler;
                    $octaneProfiler->install($sandbox, $laravelTimer);
                }
                try {
                    try {
                        $response = $gateway->handle($request);
                    } catch (Throwable $e) {
                        $laravelTimer->markException();
                        throw $e;
                    }
                    $laravelTimer->markHandleEnd();
                    $tTerm = hrtime(true);
                    $gateway->terminate($request, $response);
                    $termUs = (int) ((hrtime(true) - $tTerm) / 1000);
                    $laravelSpans = $laravelTimer->finish($termUs);
                    if ($octaneProfiler !== null) {
                        foreach ($octaneProfiler->spansForHeader() as $key => $us) {
                            $laravelSpans[$key] = $us;
                        }
                    }
                    $laravelUs = (int) ((hrtime(true) - $tLaravel) / 1000);

                    $tResp = hrtime(true);
                    $packed = $this->packSymfonyResponse($response);
                    $respUs = (int) ((hrtime(true) - $tResp) / 1000);
                } finally {
                    $octaneProfiler?->uninstall($sandbox);
                }
            } else {
                $gateway = new ApplicationGateway($app, $sandbox);
                if ($this->terminateFastpathEnabled($sandbox)) {
                    $innerKernel = $sandbox->make(\Illuminate\Contracts\Http\Kernel::class);
                    if (! $innerKernel instanceof TerminateOptimizingKernel
                        && ! $innerKernel instanceof ProfilingHttpKernel) {
                        $wrapped = new TerminateOptimizingKernel($innerKernel);
                        $sandbox->instance(\Illuminate\Contracts\Http\Kernel::class, $wrapped);
                        $sandbox->instance($innerKernel::class, $wrapped);
                    }
                }
                $response = $gateway->handle($request);
                $gateway->terminate($request, $response);
                $packed = $this->packSymfonyResponse($response);
            }
        } finally {
            if ($timing) {
                $tCleanup = hrtime(true);
            }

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

            if ($timing) {
                $cleanupUs = (int) ((hrtime(true) - $tCleanup) / 1000);
            }
        }

        if ($packed === null) {
            throw new RuntimeException('Octane handler produced no response.');
        }

        if ($timing) {
            $header = [
                'decode' => $this->lastDecodeUs,
                'hydrate' => $hydrateUs,
                'octane' => $octaneUs,
                'laravel' => $laravelUs,
                'resp' => $respUs,
                'cleanup' => $cleanupUs,
            ];
            foreach ($laravelSpans as $key => $us) {
                $header['l.'.$key] = $us;
            }
            $header['h.server'] = $this->lastHydrateDetailUs['server'];
            $header['h.cookies'] = $this->lastHydrateDetailUs['cookies'];
            $header['h.create'] = $this->lastHydrateDetailUs['create'];
            self::attachPathTimingHeader($packed, $header);
        }

        return $packed;
    }

    /**
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function handleViaApplication(Request $request, bool $timing = false, int $hydrateUs = 0): array
    {
        /** @var Application $app */
        $app = $this->app;

        $laravelUs = 0;
        $respUs = 0;
        $cleanupUs = 0;
        /** @var array{status: int, headers: array<string, string>, body: string}|null $packed */
        $packed = null;

        try {
            if ($timing) {
                $tLaravel = hrtime(true);
            }

            if (method_exists($app, 'handleRequest')) {
                $response = $app->handleRequest($request);
            } else {
                $kernel = $app->make(\Illuminate\Contracts\Http\Kernel::class);
                $response = $kernel->handle($request);
                $kernel->terminate($request, $response);
            }

            if ($timing) {
                $laravelUs = (int) ((hrtime(true) - $tLaravel) / 1000);
                $tResp = hrtime(true);
                $packed = $this->packSymfonyResponse($response);
                $respUs = (int) ((hrtime(true) - $tResp) / 1000);
            } else {
                $packed = $this->packSymfonyResponse($response);
            }
        } finally {
            if ($timing) {
                $tCleanup = hrtime(true);
            }

            if (method_exists($app, 'forgetInstance')) {
                $app->forgetInstance('request');
            }

            if ($timing) {
                $cleanupUs = (int) ((hrtime(true) - $tCleanup) / 1000);
            }
        }

        if ($packed === null) {
            throw new RuntimeException('Application handler produced no response.');
        }

        if ($timing) {
            self::attachPathTimingHeader($packed, [
                'decode' => $this->lastDecodeUs,
                'hydrate' => $hydrateUs,
                'octane' => 0,
                'laravel' => $laravelUs,
                'resp' => $respUs,
                'cleanup' => $cleanupUs,
                'h.server' => $this->lastHydrateDetailUs['server'],
                'h.cookies' => $this->lastHydrateDetailUs['cookies'],
                'h.create' => $this->lastHydrateDetailUs['create'],
            ]);
        }

        return $packed;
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
        $content = $frame['body'];
        $timing = self::pathTimingEnabled();
        $direct = self::hydrateDirectEnabled();

        if ($timing) {
            $tCookies = hrtime(true);
            $cookies = $this->parseCookies($headers['cookie'] ?? $headers['Cookie'] ?? null);
            $cookiesUs = (int) ((hrtime(true) - $tCookies) / 1000);

            $files = $this->createUploadedFiles($frame['files'] ?? []);

            $tServer = hrtime(true);
            $server = $this->buildServerBag($method, $uri, $headers, $frame['remote_addr']);
            $serverUs = (int) ((hrtime(true) - $tServer) / 1000);

            $tCreate = hrtime(true);
            $request = $direct
                ? $this->hydrateFromServerBag($method, $uri, $parameters, $cookies, $files, $server, $content)
                : Request::create($uri, $method, $parameters, $cookies, $files, $server, $content);
            $createUs = (int) ((hrtime(true) - $tCreate) / 1000);

            $this->lastHydrateDetailUs = [
                'server' => $serverUs,
                'cookies' => $cookiesUs,
                'create' => $createUs,
            ];
        } else {
            $this->lastHydrateDetailUs = ['server' => 0, 'cookies' => 0, 'create' => 0];
            $cookies = $this->parseCookies($headers['cookie'] ?? $headers['Cookie'] ?? null);
            $files = $this->createUploadedFiles($frame['files'] ?? []);
            $server = $this->buildServerBag($method, $uri, $headers, $frame['remote_addr']);
            $request = $direct
                ? $this->hydrateFromServerBag($method, $uri, $parameters, $cookies, $files, $server, $content)
                : Request::create($uri, $method, $parameters, $cookies, $files, $server, $content);
        }

        // Ensure uploaded files are visible as native Laravel uploads (test mode).
        if ($files !== []) {
            $request->files->replace($files);
        }

        return $request;
    }

    /**
     * Direct Symfony→Illuminate hydration using the already-built $_SERVER bag.
     * Skips Symfony Request::create() URI validation / re-parse (P1.2 candidate B).
     *
     * @param  array<string, string>  $parameters
     * @param  array<string, string>  $cookies
     * @param  array<string, UploadedFile|array<int, UploadedFile>>  $files
     * @param  array<string, mixed>  $server
     */
    private function hydrateFromServerBag(
        string $method,
        string $uri,
        array $parameters,
        array $cookies,
        array $files,
        array $server,
        string $content,
    ): Request {
        $query = [];
        $qs = (string) ($server['QUERY_STRING'] ?? '');
        if ($qs !== '') {
            parse_str($qs, $query);
        } else {
            $parts = parse_url($uri) ?: [];
            if (! empty($parts['query'])) {
                parse_str((string) $parts['query'], $query);
            }
        }

        // Match Symfony Request::create parameter bag split.
        switch ($method) {
            case 'POST':
            case 'PUT':
            case 'DELETE':
            case 'QUERY':
            case 'PATCH':
                $requestBag = $parameters;
                break;
            default:
                if ($parameters !== []) {
                    $query = array_replace($query, $parameters);
                }
                $requestBag = [];
                break;
        }

        $base = new SymfonyRequest($query, $requestBag, [], $cookies, [], $server, $content);

        return Request::createFromBase($base);
    }

    /** P1.2 experimental — OFF by default (TIMING=0 A/B → NO_NET_WIN). */
    private static function hydrateDirectEnabled(): bool
    {
        $v = getenv('REARM_OCTANE_HYDRATE_DIRECT');
        if (! is_string($v) || $v === '') {
            return false;
        }

        return filter_var($v, FILTER_VALIDATE_BOOLEAN);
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
