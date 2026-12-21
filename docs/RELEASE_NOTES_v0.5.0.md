# java-rust-dubbo 0.5.0

## English

Introduces declarative consumer/provider setup with build-time client codegen while keeping the data plane in Rust.

- **Client Codegen:** Adds `@GenerateNativeDubboClient` (`codegen` classifier) for typed async and JSON handles.
- **Binding & Discovery:** Adds `DubboServiceBinding`, bounded read-retry policy, and static (K8s DNS) or ZK discovery.
- **Release Compatibility:** Aligns `com.reactor:java-rust-dubbo:0.5.0` with `rust-java-rest:4.0.0`; Dubbo ABI 7 unchanged.

---

## Türkçe

Veri düzlemini Rust'ta tutarak derleme zamanı istemci kod üretimiyle declarative consumer/provider kurulumu sunar.

- **Client Codegen:** Reflection olmadan tipli asenkron çağrı ve native JSON handle üreten `@GenerateNativeDubboClient` geldi.
- **Bağlama ve Keşif:** `DubboServiceBinding`, sınırlı okuma retry politikası ve statik (K8s DNS) ya da ZK keşfi sunar.
- **Sürüm Uyumu:** `java-rust-dubbo:0.5.0` sürümünü `rust-java-rest:4.0.0` ile hizalar; Dubbo ABI 7 değişmemiştir.
