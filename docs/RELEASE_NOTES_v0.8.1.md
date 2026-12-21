# java-rust-dubbo 0.8.1

## English

Adds an explicit startup hook for observing low-overhead native providers without restoring the Dubbo filter chain.

- **Dispatcher Observation:** Adds `ModuleContext.decorateDispatchers(ProviderDispatcherDecorator)` for Glowroot 0.7.0.
- **Cleanup & Alignment:** Extends partial startup cleanup to `Error`; Java-only patch for REST 4.7.0 and Dubbo ABI 7.

---

## Türkçe

Apache Dubbo filtre zincirini açmadan düşük yüklü native provider'ları izlemek için açık bir başlangıç kancası ekler.

- **Yönlendirici Gözlemi:** Sınırlı telemetri (Glowroot 0.7.0) için `ModuleContext.decorateDispatchers` kancası eklendi.
- **Temizlik ve Uyum:** Başlangıç temizliği `Error` durumlarını kapsar; REST 4.7.0 ve Dubbo ABI 7 uyumlu Java yamasıdır.
