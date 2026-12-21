# java-rust-dubbo 0.16.0

## English

Optimizes template-based native requests, provider dispatch matching, and ecosystem alignment on 4.16.0.

- **Template Native Requests:** Cuts call encoding overhead: +6.69% RPS, -6.28% CPU/req, -5.12% p50, -1.72 MiB peak RSS.
- **Fast Provider Dispatch:** Adds single-candidate dispatch and unrolled common param matching to trim per-RPC overhead.
- **Ecosystem Alignment:** Aligns `java-rust-dubbo` and `native-provider` with `rust-java-rest` 4.16.0; ABIs unchanged.

---

## Türkçe

Şablon tabanlı native istekleri, provider yönlendirme eşleştirmesini ve 4.16.0 ekosistem hizalamasını optimize eder.

- **Şablon Native İstekler:** Çağrı kodlama yükünü düşürerek +%6,69 RPS, -%6,28 CPU, -%5,12 medyan ve -1,72 MiB tepe RSS sağlar.
- **Hızlı Provider Eşleme:** Tek adaylı hızlı yönlendirme ve yaygın parametre açılımı ile RPC başı ek yükü azaltır.
- **Ekosistem Uyumu:** `java-rust-dubbo` ve `native-provider` paketlerini `rust-java-rest` 4.16.0 ile hizalar; ABI korundu.
