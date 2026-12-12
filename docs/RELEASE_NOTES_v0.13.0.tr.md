# Java-Rust Dubbo 0.13.0

[English](RELEASE_NOTES_v0.13.0.md) | [Türkçe](RELEASE_NOTES_v0.13.0.tr.md)

Rust Dubbo aktarım katmanı, Java serileştirme kodeği ve doğrudan sağlayıcı yönlendirme yollarında yüksek verimlilik, düşük gecikme ve önemli bellek kazanımları sunar.

### Öne Çıkanlar
- **Çalışma Zamanı ve Dönüştürme:** Tamamlama gövdesi eşzamanlılık izinleri (varsayılan `32` vs. `4`) ölçeklendirildi; kilitsiz hızlı yol, kalıcı JNI iş parçacığı bağlantısı ve sınıf bazlı önbellekli alan sıralaması ile sıfır tahsisli Hessian-JSON dönüştürmesi eklendi.
- **Kodek ve Sağlayıcı Yönlendirmesi:** Senkronize akışlar iş parçacığına özel yeniden kullanılabilir tamponlarla değiştirildi, yazıcı havuzu 16 yuvaya çıkarıldı ve geriye dönük uyumlu kutulamasız doğrudan sağlayıcı yönlendirmesi eklendi.
- **Performans:** OpenJ9 21 üzerinde (16 eşzamanlılık, 0 hata) **+%93,70 RPS** (`2.231 -> 4.323`), **-%25,69 p99 gecikme** (`8,19 -> 6,06 ms`), **-%45,65 CPU/istek**, **-0,32 MiB** kararlı RSS ve **-48,35 MiB** tepe RSS iyileşmesi doğrulandı.
- **Uyumluluk:** `com.reactor:java-rust-dubbo:0.13.0` ve `native-provider` (`0.13.0`) modüllerini REST/platform `4.13.0` ile hizalar; Dubbo JNI ABI `7` ve Spring Dubbo ABI `3` değişmemiştir.
