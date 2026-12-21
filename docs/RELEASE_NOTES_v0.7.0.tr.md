# java-rust-dubbo 0.7.0

İsteğe bağlı native Dubbo istemci tanımlarını derlemede declarative hale getirir ve `rust-java-rest:4.2.0` ile hizalanır.

- **Statik Koruma:** Yanlışlıkla yapılan ZooKeeper ayarlarını reddeden `@EnableNativeDubboClients(staticOnly = true)` eklendi.
- **Koşullu Codegen:** `enabledProperty`, `havingValue`, `matchIfMissing` eklendi; işlemciler `codegen` JAR'ında izole edildi.
- **ABI Uyumu:** `java-rust-dubbo:0.7.0` sürümünü `rust-java-rest:4.2.0` ile kullanın; REST 26, Dubbo 7, Redis 6 korundu.
