# java-rust-dubbo 0.18.0

Dubbo ABI 7 uyumluluğunu koruyarak JCA, JUL, Stream, regex ve provider codegen lambda sınıf yükünü kaldırır.

- **Sıfır JCA/JUL/Stream Açılışı:** Saf Java SHA-256 staging ve döngü tabanlı ayar okuma JCA/JUL/Stream yükünü sıfırlar.
- **Sıfır-Lambda Provider Codegen:** Üretilen provider sınıflarında `LambdaMetafactory` çağrıları 5'ten 0'a indirildi.
- **Ölçülü OpenJ9 Kazancı:** Provider açılışında 198 sınıf (-%19,3, -11,3 MiB RSS) ve consumer süresinde %24 hızlanma.
