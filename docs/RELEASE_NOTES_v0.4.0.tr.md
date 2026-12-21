# java-rust-dubbo 0.4.0

`java-rust-dubbo` 0.4.0, uyumlu Java API'lerini koruyarak native thread ve bağlantı havuzu bellek kullanımını azaltır.

- **Thread Stack Ayarı:** `reactor.dubbo.native-thread-stack-bytes` (128 KiB–8 MiB) eklendi; varsayılan stack 256 KiB oldu.
- **Aktarım Yalıtımı:** `blocking` ve `tokio-demux` istemcileri yalnız kendi havuzunu ayırır; REST 3.4.0 (ABI 6) uyumludur.
