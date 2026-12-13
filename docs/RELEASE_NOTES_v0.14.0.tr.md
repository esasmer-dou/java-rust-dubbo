# Java-Rust Dubbo 0.14.0

[English](RELEASE_NOTES_v0.14.0.md) | [Türkçe](RELEASE_NOTES_v0.14.0.tr.md)

`java-rust-dubbo` ve `native-provider` modüllerini `4.14.0` REST/native çalışma zamanı ve `0.13.0` Spring Boot Dubbo hattıyla hizalar; güncel native çalışma zamanındaki HTTP/JNI sıcak yol iyileştirmelerinden doğrudan yararlanır.

### Öne Çıkanlar
- **Ekosistem Hizalaması:** `com.reactor:java-rust-dubbo:0.14.0` ve `native-provider` (`0.14.0`) modülleri `rust-java-rest` `4.14.0` ve `4.14.0` `rust-spring` native çalışma zamanıyla (hızlı HTTP/1.1 motoru, kompakt rota metaverisi, havuzlu ikili JNI zarfları ve hizalı gecikme histogramları) güncellendi.
- **Uyumluluk:** Dubbo JNI ABI `7`, Spring Dubbo ABI `3` ve mevcut tüm tüketici/sağlayıcı sözleşmeleri kırıcı API değişikliği olmadan korunur.
