# java-rust-dubbo 0.18.0

## English

Eliminates JCA, JUL, Stream, regex, and provider codegen lambda class loading while keeping Dubbo ABI 7 unchanged.

- **Zero-JCA/JUL/Stream Startup:** Pure-Java SHA-256 staging and loop-based config parsing remove JCA, JUL, and Stream loads.
- **Zero-Lambda Provider Codegen:** Native provider processor emits direct static classes (5 to 0 `LambdaMetafactory`).
- **Measured OpenJ9 Gains:** Cuts provider startup by 198 classes (-19.3%, -11.3 MiB RSS) and consumer wall time by 24%.

---

## Türkçe

Dubbo ABI 7 uyumluluğunu koruyarak JCA, JUL, Stream, regex ve provider codegen lambda sınıf yükünü kaldırır.

- **Sıfır JCA/JUL/Stream Açılışı:** Saf Java SHA-256 staging ve döngü tabanlı ayar okuma JCA/JUL/Stream yükünü sıfırlar.
- **Sıfır-Lambda Provider Codegen:** Üretilen provider sınıflarında `LambdaMetafactory` çağrıları 5'ten 0'a indirildi.
- **Ölçülü OpenJ9 Kazancı:** Provider açılışında 198 sınıf (-%19,3, -11,3 MiB RSS) ve consumer süresinde %24 hızlanma.
