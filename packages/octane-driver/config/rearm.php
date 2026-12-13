<?php

/**
 * Defaults merged into config('octane.rearm').
 * Publish and/or copy the 'rearm' key into your app's config/octane.php.
 *
 * @return array{rearm: array<string, mixed>}
 */
return [

    'rearm' => [

        /*
        | Absolute path to the rearm-server binary (or name on PATH).
        */
        'bin' => env('REARM_BIN', 'rearm-server'),

        /*
        | HTTP/1.1 listen address (host:port).
        */
        'http_addr' => env('REARM_HTTP_ADDR', '0.0.0.0:8000'),

        /*
        | Opt-in HTTP/3 (QUIC). Requires cert + key when true.
        */
        'http3' => env('REARM_HTTP3', false),
        'http3_addr' => env('REARM_HTTP3_ADDR', '0.0.0.0:4433'),
        'cert' => env('REARM_CERT'),
        'key' => env('REARM_KEY'),

        /*
        | Elastic PHP worker pool (short / default).
        */
        'workers' => env('REARM_WORKERS', 8),
        'workers_max' => env('REARM_WORKERS_MAX', 16),

        /*
        | Long pool (empty long_paths = single shared pool).
        */
        'long_paths' => env('REARM_LONG_PATHS', ''),
        'long_workers' => env('REARM_LONG_WORKERS', 4),
        'long_workers_max' => env('REARM_LONG_WORKERS_MAX', 6),

        /*
        | Scale / recycle.
        */
        'scale_up_waiters' => env('REARM_SCALE_UP_WAITERS', 2),
        'scale_up_queue_ms' => env('REARM_SCALE_UP_QUEUE_MS', 25),
        'scale_up_cooldown_ms' => env('REARM_SCALE_UP_COOLDOWN_MS', 250),
        'scale_up_batch' => env('REARM_SCALE_UP_BATCH', 4),
        'scale_down_idle_ms' => env('REARM_SCALE_DOWN_IDLE_MS', 5_000),
        'scale_down_grace_ms' => env('REARM_SCALE_DOWN_GRACE_MS', 15_000),
        'scale_down_batch' => env('REARM_SCALE_DOWN_BATCH', 1),
        'memory_limit_mb' => env('REARM_MEMORY_LIMIT_MB', 512),
        'max_requests' => env('REARM_MAX_REQUESTS', 0),
        'fork_scale' => env('REARM_FORK_SCALE', true),
        'metrics_token' => env('REARM_METRICS_TOKEN', ''),
        'max_body_bytes' => env('REARM_MAX_BODY_BYTES', 64 * 1024 * 1024),
        'max_pending' => env('REARM_MAX_PENDING', 1024),
        'multipart_max_parts' => env('REARM_MULTIPART_MAX_PARTS', 128),
        'multipart_max_field_bytes' => env('REARM_MULTIPART_MAX_FIELD_BYTES', 1024 * 1024),
        'multipart_max_file_bytes' => env('REARM_MULTIPART_MAX_FILE_BYTES', 64 * 1024 * 1024),
        'multipart_max_total_bytes' => env('REARM_MULTIPART_MAX_TOTAL_BYTES', 64 * 1024 * 1024),
        'max_inflight' => env('REARM_MAX_INFLIGHT', 2048),
        'max_inflight_bytes' => env('REARM_MAX_INFLIGHT_BYTES', 256 * 1024 * 1024),
        'max_connections' => env('REARM_MAX_CONNECTIONS', 4096),
        'shutdown_drain_secs' => env('REARM_SHUTDOWN_DRAIN_SECS', 5),

        /*
        | Paths / runtime.
        */
        'php_bin' => env('REARM_PHP_BIN', 'php'),
        'worker_script' => env('REARM_WORKER_SCRIPT'),
        'app_root' => env('REARM_APP_ROOT'),
        'upload_dir' => env('REARM_UPLOAD_DIR'),
        'sock_dir' => env('REARM_SOCK_DIR', '/tmp/rearm-socks'),
        'compress' => env('REARM_COMPRESS', 'brotli'),

        /*
        | Deferred client wait (X-Rearm-Defer-Ms).
        */
        'defer_max_ms' => env('REARM_DEFER_MAX_MS', 300_000),
        'defer_chunk_ms' => env('REARM_DEFER_CHUNK_MS', 250),

        /*
        | Replace Octane Flush* listeners with Rearm fast-path equivalents
        | (same semantics; skip work when state is already clean / never started).
        */
        'flush_fastpath' => env('REARM_OCTANE_FLUSH_FASTPATH', true),

        /*
        | Skip container make() for middleware classes known to lack terminate().
        | Default off until P1.1c A/B proves a win; does not skip terminable middleware.
        */
        // Default off: TIMING=0 A/B showed wrap overhead ≥ resolve savings.
        'terminate_fastpath' => env('REARM_OCTANE_TERMINATE_FASTPATH', false),

        /*
        | Collapse GiveNewApplicationInstanceTo* into one batched listener.
        | Same bind order/semantics; fewer dispatcher invocations.
        */
        // Default off: P1.1d TIMING=0 A/B → NO_NET_WIN (within noise).
        'give_new_batch' => env('REARM_OCTANE_GIVE_NEW_BATCH', false),

        /*
        | Hydration mode: false = Request::create(); true = direct Symfony→Illuminate
        | from the pre-built server bag (skips Request::create URI re-parse).
        */
        // Default off: P1.2 TIMING=0 A/B (5×alt × 500/2000 × ping/json/mixed) → NO_NET_WIN.
        'hydrate_direct' => env('REARM_OCTANE_HYDRATE_DIRECT', false),

        /*
        | IPC / path timing: 0=off, 1=aggregate stages, 2=+Octane listener detail.
        | Sample percent applies only to level 2 (1–100).
        */
        'ipc_timing' => env('REARM_IPC_TIMING', 0),
        'ipc_timing_sample_pct' => env('REARM_IPC_TIMING_SAMPLE_PCT', 100),

    ],

];
