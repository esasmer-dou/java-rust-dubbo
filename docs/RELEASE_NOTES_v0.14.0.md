# Java-Rust Dubbo 0.14.0

[English](RELEASE_NOTES_v0.14.0.md) | [Türkçe](RELEASE_NOTES_v0.14.0.tr.md)

Aligns `java-rust-dubbo` and `native-provider` with the `4.14.0` REST/native runtime and `0.13.0` Spring Boot Dubbo line, benefiting automatically from the updated native runtime and HTTP/JNI hot-path improvements.

### Highlights
- **Ecosystem Alignment:** Updates `com.reactor:java-rust-dubbo:0.14.0` and `native-provider` (`0.14.0`) to track `rust-java-rest` `4.14.0` and the `4.14.0` `rust-spring` native runtime (fast HTTP/1.1 engine, compact route metadata, pooled binary JNI envelopes, and padded latency histograms).
- **Compatibility:** Preserves Dubbo JNI ABI `7`, Spring Dubbo ABI `3`, and all existing consumer/provider contracts with zero breaking API changes.
