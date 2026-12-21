# java-rust-dubbo 0.7.2

Dubbo consumer kütüphanesini `rust-java-rest:4.4.0` ile hizalar ve native Dubbo zamanlamasını Glowroot'a bağlar.

- **Mikro Telemetri:** Native Dubbo zamanlama özetlerinin isteğe bağlı sınırlı Glowroot mikro telemetrisine akışını açar.
- **ABI Uyumu:** Consumer API ve `native-static` korundu; REST 28, Dubbo 7, Redis 6 ve Glowroot 1 ABI kullanır.
