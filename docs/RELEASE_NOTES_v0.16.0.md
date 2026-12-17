## English

Performance and ecosystem alignment release for **java-rust-dubbo** and its native provider modules, optimizing template-based native requests, provider dispatch matching, and alignment with the `4.16.0` / `0.15.0` ecosystem.

### Highlights
- **Precomputed Template Native Requests:** Reduced per-invocation request encoding overhead on native Dubbo calls, delivering +6.69% throughput, -6.28% CPU per request, -5.12% median latency, and -1.72 MiB peak RSS.
- **Fast Provider Dispatch Matching:** Added fast single-candidate dispatch and unrolled common parameter matching on the provider path, reducing per-RPC dispatch overhead.
- **Ecosystem Alignment:** Aligned with `rust-java-rest` `4.16.0`, `java-rust-dubbo-spring-boot` `0.15.0`, `java-rust-cache` `0.16.0`, and `java-rust-glowroot-agent` `0.10.0`. Native ABI contracts remain unchanged.

---

## Türkçe

Şablon tabanlı native istekleri, sağlayıcı yönlendirme eşleştirmesini ve `4.16.0` / `0.15.0` ekosistem hizalamasını optimize eden **java-rust-dubbo** ve native sağlayıcı performans sürümüdür.

### Öne Çıkanlar
- **Önceden Hazırlanmış Şablon Native İstekler:** Native Dubbo çağrılarında istek başı kodlama yükü azaltılarak +%6,69 işlem hacmi, -%6,28 CPU/istek, -%5,12 medyan gecikme ve -1,72 MiB tepe RSS kazanımı sağlandı.
- **Hızlı Sağlayıcı Yönlendirme Eşleştirmesi:** Sağlayıcı tarafında tek adaylı hızlı yönlendirme ve yaygın parametre sayıları için açılmış eşleştirme eklenerek RPC başı yük azaltıldı.
- **Ekosistem Hizalaması:** `rust-java-rest` `4.16.0`, `java-rust-dubbo-spring-boot` `0.15.0`, `java-rust-cache` `0.16.0` ve `java-rust-glowroot-agent` `0.10.0` ile uyumludur. Native ABI sözleşmeleri değişmemiştir.
