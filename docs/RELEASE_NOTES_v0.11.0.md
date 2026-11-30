# 0.11.0: Dubbo Codec & Client Hot-Path Optimizations

[English](RELEASE_NOTES_v0.11.0.md) | [Turkish](RELEASE_NOTES_v0.11.0.tr.md)

Use `com.reactor:java-rust-dubbo:0.11.0` (and the `native-provider` modules at `0.11.0`)
with REST/platform `4.11.0`. Dubbo JNI ABI `7` is unchanged.

## What Changed

- **Dubbo codec & request framing (`O-01`):** Reduced temporary buffer and object allocations
  along the `NativeDubboCodec` and `NativeRequestWriter` hot paths.
- **Client invocation dispatch (`O-02`):** Reduced per-call overhead in `NativeDubboMethodInvoker`
  and pending invocation tracking.

## Measurements

Verified on EmaTech concurrent paired A/B gate (`faz1a-dubbo-c16`, OpenJ9 21 local JIT,
0 errors):

- **RPS:** **+3.89%**
- **p99:** **-0.2%**
- **Memory:** steady RSS **-1.22 MiB**, measure peak **-7.98 MiB**
