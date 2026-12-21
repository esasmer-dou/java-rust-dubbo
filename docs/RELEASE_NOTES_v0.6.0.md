# java-rust-dubbo 0.6.0

## English

Simplifies multi-interface native Dubbo consumer configuration while keeping handlers and business logic in Java.

- **Multi-Interface Client:** Supports repeatable `@GenerateNativeDubboClient` with `@EnableNativeDubboClients` on one pool.
- **Build Validation:** Supports inherited concrete methods, rejects bad contracts at build time, isolates `codegen`.
- **Async & Compatibility:** Generates typed async and native JSON handles; pairs with `rust-java-rest:4.1.0` (ABI 7).

---

## Türkçe

İş mantığı ve doğrulamayı Java'da tutarak çok arayüzlü native Dubbo consumer yapılandırmasını sadeleştirir.

- **Çoklu İstemci:** Tek aktarım üzerinde tekrarlanabilir `@GenerateNativeDubboClient` ve `@EnableNativeDubboClients` sunar.
- **Derleme Doğrulaması:** Kalıtılan somut metotları destekler; geçersiz sözleşmeleri derlemede durdurur, `codegen` yalıtır.
- **Asenkron ve Uyum:** Tipli asenkron ve native JSON handle üretir; `rust-java-rest:4.1.0` ile uyumludur (ABI 7).
