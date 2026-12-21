# java-rust-dubbo 0.16.0

Şablon tabanlı native istekleri, provider yönlendirme eşleştirmesini ve 4.16.0 ekosistem hizalamasını optimize eder.

- **Şablon Native İstekler:** Çağrı kodlama yükünü düşürerek +%6,69 RPS, -%6,28 CPU, -%5,12 medyan ve -1,72 MiB tepe RSS sağlar.
- **Hızlı Provider Eşleme:** Tek adaylı hızlı yönlendirme ve yaygın parametre açılımı ile RPC başı ek yükü azaltır.
- **Ekosistem Uyumu:** `java-rust-dubbo` ve `native-provider` paketlerini `rust-java-rest` 4.16.0 ile hizalar; ABI korundu.
