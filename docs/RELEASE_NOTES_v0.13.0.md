# java-rust-dubbo 0.13.0

## English

Delivers major throughput, latency, and memory gains across Rust Dubbo transport, Java codec, and provider dispatch.

- **Runtime & Codec:** Scales completion permits (4->32), adds persistent JNI attach, zero-alloc transcode, 16-slot pool.
- **OpenJ9 Benchmarks:** Verified at c16 (0 err): +93.70% RPS (2,231->4,323), -25.69% p99, -45.65% CPU, -48.35 MiB peak.
- **Release Compatibility:** Aligns `0.13.0` and `native-provider` with REST 4.13.0; Dubbo ABI 7 and Spring 3 unchanged.

---

## Türkçe

Rust Dubbo aktarımı, Java codec ve doğrudan provider yönlendirme yollarında yüksek RPS ve bellek kazanımı sunar.

- **Runtime ve Codec:** Tamamlama izni 4->32 oldu; kalıcı JNI bağlantısı, sıfır tahsisli dönüştürme ve 16 yuva eklendi.
- **OpenJ9 Ölçümleri:** 16 eşzamanlılıkta (0 hata): +%93,70 RPS (2.231->4.323), -%25,69 p99, -%45,65 CPU, -48,35 MiB tepe.
- **Sürüm Uyumu:** `0.13.0` ve `native-provider` modüllerini REST 4.13.0 ile hizalar; Dubbo ABI 7 ve Spring 3 değişmedi.
