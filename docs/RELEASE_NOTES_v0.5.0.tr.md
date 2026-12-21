# java-rust-dubbo 0.5.0

Veri düzlemini Rust'ta tutarak derleme zamanı istemci kod üretimiyle declarative consumer/provider kurulumu sunar.

- **Client Codegen:** Reflection olmadan tipli asenkron çağrı ve native JSON handle üreten `@GenerateNativeDubboClient` geldi.
- **Bağlama ve Keşif:** `DubboServiceBinding`, sınırlı okuma retry politikası ve statik (K8s DNS) ya da ZK keşfi sunar.
- **Sürüm Uyumu:** `java-rust-dubbo:0.5.0` sürümünü `rust-java-rest:4.0.0` ile hizalar; Dubbo ABI 7 değişmemiştir.
