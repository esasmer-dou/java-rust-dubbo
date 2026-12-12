# 0.13.0: M-03 Dubbo Demux Eşzamanlılık Açılımı, Kilitsiz Codec ve Doğrudan Provider Dispatch

[English](RELEASE_NOTES_v0.13.0.md) | [Turkish](RELEASE_NOTES_v0.13.0.tr.md)

`com.reactor:java-rust-dubbo:0.13.0` (ve `0.13.0` sürümündeki `native-provider` modüllerini)
REST/platform `4.13.0` ve `rust-spring` `d72c2ae` ile birlikte kullanın. Dubbo JNI ABI `7` ve
Spring Dubbo ABI `3` değişmedi (`K-001`).

## Neler Değişti

- **Rust Dubbo `tokio-demux` ve Hessian→JSON dönüştürme (`M-03`, `rust-spring` `d72c2ae`):**
  `completion_body_budget` izinleri `workers * 16` (`32`, eskiden `4`) seviyesine ölçeklendi ve
  `try_acquire_owned()` hızlı yolu eklendi; tamamlama worker'larında kalıcı daemon `JNIEnv`
  bağlantısı ve yerel çerçevesiz `NativeJson` hızlı yolu kullanıldı; beklemesiz 64-slot
  `fast_clients()`, `OnceLock` şema/plan tabloları, 4 KiB stack paketli istek tamponu, ödünç
  `JavaStr`, 4 KiB `BufReader` ile `Option` demux ve sınıf başına önbellekli alan sırasıyla
  sıfır-tahsis `dubbo_json` dönüştürücüsü eklendi.
- **Java codec, `NativeRequestWriter` ve kutusuz `native-provider` dispatch (`M-03`):**
  `NativeDubboCodec` içindeki senkronize `ByteArrayOutputStream` yerine `ReusableByteArrayOutputStream`
  getirildi, `ScopedPlan` timeout başına önceden kodlanmış eklentileri önbellekledi,
  `NativeRequestWriter.POOL` 16 thread-hash'li slota genişletildi, sınırsız
  `ProviderConcurrencyGate` için noop hızlı yolu ve geriye uyumlu kutusuz
  `NativeServiceContract.dispatchDirect(...)` kod üretimi eklendi.
- **Ölçülen eşli A/B (`m03-dubbo-c16`, c=16, OpenJ9 21 `-XX:-UseJITServer`, 6 çift, 0 hata):**
  **RPS +%93,70** PASS (`2.231 -> 4.323`, %95 GA `[+91,87%, +95,56%]`), **p99 -%25,69** PASS
  (`8,19 -> 6,06 ms`, pooled **-%17,9**), **CPU/istek -%45,65** (`403,6 -> 219,3 us`), steady RSS
  **-0,32 MiB** PASS, steady/post-idle anon `+0,04 / +0,04 MiB` PASS, yaşam boyu tepe **-48,35 MiB**.
