# java-rust-dubbo 0.17.0

## English

Hardens native Dubbo FFI guards, OpenMetrics transport telemetry, and hot-path allocation budgets while keeping ABI 7 unchanged.

- **FFI Safety & Fuzzing:** Aligns with `rust-spring v4.17.0` JNI boundary guards, zero-panic lints, and frame fuzzing.
- **Observability:** Exposes typed Prometheus metrics for Dubbo transport pools, queues, and native JNI guard counters.
- **Allocation Gate:** Enforces per-request `bytes/req` budget tests; aligns with `rust-java-rest` 4.17.0 and cache 0.17.0.

---

## Türkçe

ABI 7 sözleşmesini koruyarak native Dubbo FFI korumalarını, OpenMetrics aktarım metriklerini ve allocation bütçelerini sertleştirir.

- **FFI Güvenliği ve Fuzzing:** `rust-spring v4.17.0` JNI guard korumaları, sıfır panic lint'leri ve frame fuzzing ile uyumludur.
- **Gözlemlenebilirlik:** Dubbo aktarım havuzu, kuyruk ve JNI guard sayaçları standart Prometheus metrikleriyle açıldı.
- **Allocation Kapısı:** İstek başı `bytes/req` bütçe testleri eklendi; `rust-java-rest` 4.17.0 ve cache 0.17.0 ile uyumludur.
