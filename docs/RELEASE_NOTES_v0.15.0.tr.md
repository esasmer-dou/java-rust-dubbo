# java-rust-dubbo 0.15.0

`java-rust-dubbo` 0.15.0; Hessian2 DTO çözümleme, asenkron çoklama ve 4.15.0 uyumlu native provider sunar.

- **Konumsal Hessian2:** Kanonik DTO yüklerinde alan haritası tahsisi kalktı ve istemci tamponları yeniden kullanıldı.
- **Asenkron Çoklama:** Native aktarım yükü düştü (+%1,3 RPS, -%1,8 p99, -0,11 MiB RSS); yalın provider hızlı yolu açıldı.
- **Ekosistem Uyumu:** `java-rust-dubbo` ve `native-provider` 0.15.0 paketlerini REST 4.15.0 ile eşitler; Dubbo ABI 7.
