# Java-Rust Dubbo 0.13.0

[English](RELEASE_NOTES_v0.13.0.md) | [Türkçe](RELEASE_NOTES_v0.13.0.tr.md)

Delivers major throughput, latency, and memory efficiency gains across the Rust Dubbo transport, Java serialization codec, and direct provider dispatch paths.

### Highlights
- **Runtime & Transcoding:** Scaled completion body concurrency permits (default `32` vs. `4`) with a non-blocking fast path, persistent JNI worker attachment, and zero-allocation Hessian-to-JSON transcoding using per-class cached field ordering and 4 KiB stack-packed buffers.
- **Codec & Provider Dispatch:** Replaced synchronized codec streams with reusable worker-local buffers, expanded thread-hashed writer pooling to 16 slots, and added backwards-compatible zero-boxing direct provider dispatch.
- **Performance:** Verified on OpenJ9 21 (16-concurrency, 0 errors) with **+93.70% RPS** (`2,231 -> 4,323`), **-25.69% p99 latency** (`8.19 -> 6.06 ms`), **-45.65% CPU/req**, **-0.32 MiB** steady RSS, and **-48.35 MiB** lifetime peak RSS.
- **Compatibility:** Aligns `com.reactor:java-rust-dubbo:0.13.0` and `native-provider` (`0.13.0`) with REST/platform `4.13.0`; Dubbo JNI ABI `7` and Spring Dubbo ABI `3` remain unchanged.
