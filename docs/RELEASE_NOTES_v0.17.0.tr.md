# java-rust-dubbo 0.17.0

ABI 7 sözleşmesini koruyarak native Dubbo FFI korumalarını, OpenMetrics aktarım metriklerini ve allocation bütçelerini sertleştirir.

- **FFI Güvenliği ve Fuzzing:** `rust-spring v4.17.0` JNI guard korumaları, sıfır panic lint'leri ve frame fuzzing ile uyumludur.
- **Gözlemlenebilirlik:** Dubbo aktarım havuzu, kuyruk ve JNI guard sayaçları standart Prometheus metrikleriyle açıldı.
- **Allocation Kapısı:** İstek başı `bytes/req` bütçe testleri eklendi; `rust-java-rest` 4.17.0 ve cache 0.17.0 ile uyumludur.
