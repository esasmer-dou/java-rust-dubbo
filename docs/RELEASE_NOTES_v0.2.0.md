# java-rust-dubbo 0.2.0

## English

`java-rust-dubbo` 0.2.0 introduces `NativeResponseHandle` to forward provider responses without Java heap copies.

- **Zero-Copy Response:** Adds `NativeResponseHandle` for no-arg `byte[]` JSON methods and cleans up timed-out futures.
- **Release Compatibility:** Pairs with `rust-java-rest:3.2.5`; existing `byte[]`, DTO, ZooKeeper, and official paths kept.

---

## Türkçe

`java-rust-dubbo` 0.2.0, Dubbo provider yanıtlarını Java heap kopyası olmadan ileten `NativeResponseHandle` yolunu sunar.

- **Sıfır Kopya Yanıt:** Argümansız `byte[]` JSON metotları için `NativeResponseHandle` eklendi; future temizliği iyileşti.
- **Sürüm Uyumu:** `rust-java-rest:3.2.5` ile eşleşir; mevcut `byte[]`, DTO, ZooKeeper ve resmi mod yolları korunmuştur.
