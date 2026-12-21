# java-rust-dubbo 0.8.1

Apache Dubbo filtre zincirini açmadan düşük yüklü native provider'ları izlemek için açık bir başlangıç kancası ekler.

- **Yönlendirici Gözlemi:** Sınırlı telemetri (Glowroot 0.7.0) için `ModuleContext.decorateDispatchers` kancası eklendi.
- **Temizlik ve Uyum:** Başlangıç temizliği `Error` durumlarını kapsar; REST 4.7.0 ve Dubbo ABI 7 uyumlu Java yamasıdır.
