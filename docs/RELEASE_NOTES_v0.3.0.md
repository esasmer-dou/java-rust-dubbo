# java-rust-dubbo 0.3.0

## English

`java-rust-dubbo` 0.3.0 cuts boilerplate and hardens provider, registry, and consumer lifecycle stability.

- **Declarative Lifecycle:** Adds `DubboApplicationProperties` and `DubboProviderApplication` for deterministic shutdown.
- **Gates & Hardening:** Adds concurrency gates, method handles, ZooKeeper coalesced refresh, and leaner `native-static`.
- **ABI Compatibility:** Preserves Dubbo native ABI 5, existing property keys, and consumer/provider interfaces.

---

## Türkçe

`java-rust-dubbo` 0.3.0, başlangıç kodlarını azaltır; provider, registry ve native consumer yaşam döngüsünü güçlendirir.

- **Yaşam Döngüsü:** Deterministik kayıt ve kapanış için `DubboApplicationProperties` ve `DubboProviderApplication` geldi.
- **Eşzamanlılık ve Sağlamlık:** Eşzamanlılık kapıları, metot handle'ları, ZK birleşik yenileme ve yalın `native-static` eklendi.
- **ABI Uyumu:** Dubbo native ABI 5, mevcut özellik anahtarları ve consumer/provider arayüzleri değiştirilmeden korundu.
