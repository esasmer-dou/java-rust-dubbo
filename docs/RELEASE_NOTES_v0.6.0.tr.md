# java-rust-dubbo 0.6.0

İş mantığı ve doğrulamayı Java'da tutarak çok arayüzlü native Dubbo consumer yapılandırmasını sadeleştirir.

- **Çoklu İstemci:** Tek aktarım üzerinde tekrarlanabilir `@GenerateNativeDubboClient` ve `@EnableNativeDubboClients` sunar.
- **Derleme Doğrulaması:** Kalıtılan somut metotları destekler; geçersiz sözleşmeleri derlemede durdurur, `codegen` yalıtır.
- **Asenkron ve Uyum:** Tipli asenkron ve native JSON handle üretir; `rust-java-rest:4.1.0` ile uyumludur (ABI 7).
