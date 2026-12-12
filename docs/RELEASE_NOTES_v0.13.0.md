# 0.13.0: M-03 Dubbo Demux Concurrency Unlock, Zero-Sync Codec & Direct Provider Dispatch

[English](RELEASE_NOTES_v0.13.0.md) | [Turkish](RELEASE_NOTES_v0.13.0.tr.md)

Use `com.reactor:java-rust-dubbo:0.13.0` (and the `native-provider` modules at `0.13.0`)
with REST/platform `4.13.0` and `rust-spring` `d72c2ae`. Dubbo JNI ABI `7` and Spring Dubbo
ABI `3` are unchanged (`K-001`).

## What Changed

- **Rust Dubbo `tokio-demux` & Hessian→JSON transcode (`M-03`, `rust-spring` `d72c2ae`):**
  Scaled `completion_body_budget` permits (`workers * 16`, bounded by queue, default `32` vs `4`)
  with a `try_acquire_owned()` zero-timer fast path; kept persistent daemon `JNIEnv` attachment
  and zero-local-frame `NativeJson` completion on completion workers; added wait-free 64-slot
  `fast_clients()`, `OnceLock` schema/plan fast tables, 4 KiB stack packed request buffers,
  borrowed `JavaStr` reads, `Option` demux with 4 KiB `BufReader`, and zero-alloc `dubbo_json`
  transcode with per-`Class` cached field order.
- **Java codec, `NativeRequestWriter` & zero-boxing `native-provider` dispatch (`M-03`):**
  Replaced synchronized `ByteArrayOutputStream` with unsynchronized `ReusableByteArrayOutputStream`
  in `NativeDubboCodec`, cached pre-encoded attachment bytes per timeout in `ScopedPlan`,
  expanded `NativeRequestWriter.POOL` to 16 thread-hashed slots with unrolled primitives, added
  `ProviderConcurrencyGate.isUnbounded()` noop fast path, and generated backwards-compatible
  zero-boxing `NativeServiceContract.dispatchDirect(...)` with thread-hashed context borrowing.
- **Measured paired A/B (`m03-dubbo-c16`, c=16, OpenJ9 21 `-XX:-UseJITServer`, 6 pairs, 0 errors):**
  **RPS +93.70%** PASS (`2,231 -> 4,323`, 95% CI `[+91.87%, +95.56%]`), **p99 -25.69%** PASS
  (`8.19 -> 6.06 ms`, pooled **-17.9%**), **CPU/req -45.65%** (`403.6 -> 219.3 us`), steady RSS
  **-0.32 MiB** PASS, steady/post-idle anon `+0.04 / +0.04 MiB` PASS, lifetime peak **-48.35 MiB**.
