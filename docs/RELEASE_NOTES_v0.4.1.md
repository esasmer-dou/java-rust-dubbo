# java-rust-dubbo 0.4.1

## English

`java-rust-dubbo` 0.4.1 makes provider capacity explicit and ensures safe native connection reuse across restarts.

- **Capacity & Resilience:** Adds bounded executor limits, `native-idle-connection-ttl-ms`, liveness checks, zero-byte retry.
- **Efficiency Gains:** Write tests cut RAM 93.11->67.55 MiB (224->26 threads), RPS 202.15->353.39, p99 199.86->151.21.
- **Release Compatibility:** Pairs with `rust-java-rest:3.4.1` (REST 24, Dubbo 7, Redis 6); requires ABI 7 binary.

---

## Türkçe

`java-rust-dubbo` 0.4.1, provider kapasitesini sınırlar ve yeniden başlatmalarda güvenli native bağlantı kullanımı sağlar.

- **Kapasite ve Direnç:** Sınırlı executor, `native-idle-connection-ttl-ms`, soket canlılık kontrolü ve sıfır bayt retry geldi.
- **Verimlilik Kazanımı:** Yazmada bellek 93,11->67,55 MiB (224->26 thread), RPS 202,15->353,39, p99 199,86->151,21 ms oldu.
- **Sürüm Uyumu:** `rust-java-rest:3.4.1` (REST 24, Dubbo 7, Redis 6) ile eşleşir; native ABI 7 gerektirir.
