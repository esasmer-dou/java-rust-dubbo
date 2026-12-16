## English

Performance and ecosystem alignment release for **java-rust-dubbo** and its `native-provider` modules, optimizing Hessian2 DTO decoding, `tokio-demux` async batching, and alignment with `rust-spring v4.15.0` and `java-rust-dubbo-spring-boot v0.14.0`.

### Key Improvements
- **Positional Hessian2 Decoding & Reusable Wire Buffers:** Eliminated per-RPC field-map allocations on canonical DTO payloads and reduced buffer churn across Dubbo client invocations.
- **Native `tokio-demux` Pipeline Optimization:** Improved multiplexed async Dubbo frame batching and completion routing (**+1.30% RPS**, **-0.80% p50**, **-1.83% p99**, **-0.11 MiB steady RSS**, 0 errors on OpenJ9 21 paired A/B).
- **Native Provider Runtime Alignment:** Updated `java-rust-dubbo-native-provider*` modules to `java-rust-dubbo-runtime 0.14.0` and `rust-java-rest 4.15.0`.

### Aligned Ecosystem Versions
- `java-rust-dubbo` & `native-provider*`: `0.15.0`
- `java-rust-dubbo-spring-boot`: `0.14.0`
- `rust-java-rest` / Platform: `4.15.0`
- `rust-spring` native runtime: `4.15.0` (Dubbo ABI `7`)
- `java-rust-cache`: `0.15.0`
- `java-rust-glowroot-agent`: `0.9.0`

---

## Türkçe

Hessian2 DTO çözümleme, `tokio-demux` asenkron toplu işleme optimizasyonları ve `rust-spring v4.15.0` + `java-rust-dubbo-spring-boot v0.14.0` hizalamasını içeren **java-rust-dubbo** ve `native-provider` performans sürümüdür.

### Öne Çıkan İyileştirmeler
- **Konumsal Hessian2 Çözümleme ve Yeniden Kullanılabilir Çerçeve Tamponları:** Kanonik DTO yüklerinde istek başı alan eşleme tahsisleri kaldırıldı ve Dubbo istemci tampon devri azaltıldı.
- **Native `tokio-demux` Hat Optimizasyonu:** Çoklanmış asenkron Dubbo çerçeve toplu işleme ve tamamlama yönlendirmesi iyileştirildi (OpenJ9 21 eşleştirilmiş A/B: **+%1,30 RPS**, **-%0,80 p50**, **-%1,83 p99**, **-0,11 MiB kararlı RSS**, 0 hata).
- **Native Provider Çalışma Zamanı Hizalaması:** `java-rust-dubbo-native-provider*` modülleri `java-rust-dubbo-runtime 0.14.0` ve `rust-java-rest 4.15.0` sürümlerine güncellendi.

### Hizalı Ekosistem Sürümleri
- `java-rust-dubbo` ve `native-provider*`: `0.15.0`
- `java-rust-dubbo-spring-boot`: `0.14.0`
- `rust-java-rest` / Platform: `4.15.0`
- `rust-spring` native motoru: `4.15.0` (Dubbo ABI `7`)
- `java-rust-cache`: `0.15.0`
- `java-rust-glowroot-agent`: `0.9.0`
