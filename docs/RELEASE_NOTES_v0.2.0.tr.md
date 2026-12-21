# java-rust-dubbo 0.2.0

`java-rust-dubbo` 0.2.0, Dubbo provider yanıtlarını Java heap kopyası olmadan ileten `NativeResponseHandle` yolunu sunar.

- **Sıfır Kopya Yanıt:** Argümansız `byte[]` JSON metotları için `NativeResponseHandle` eklendi; future temizliği iyileşti.
- **Sürüm Uyumu:** `rust-java-rest:3.2.5` ile eşleşir; mevcut `byte[]`, DTO, ZooKeeper ve resmi mod yolları korunmuştur.
