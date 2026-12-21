# java-rust-dubbo 0.4.1

`java-rust-dubbo` 0.4.1, provider kapasitesini sınırlar ve yeniden başlatmalarda güvenli native bağlantı kullanımı sağlar.

- **Kapasite ve Direnç:** Sınırlı executor, `native-idle-connection-ttl-ms`, soket canlılık kontrolü ve sıfır bayt retry geldi.
- **Verimlilik Kazanımı:** Yazmada bellek 93,11->67,55 MiB (224->26 thread), RPS 202,15->353,39, p99 199,86->151,21 ms oldu.
- **Sürüm Uyumu:** `rust-java-rest:3.4.1` (REST 24, Dubbo 7, Redis 6) ile eşleşir; native ABI 7 gerektirir.
