# java-rust-dubbo 0.1.0

`java-rust-dubbo` 0.1.0, Rust-Java REST servisleri için ilk kararlı ve düşük RSS odaklı Dubbo consumer katmanını sunar.

- **Düşük RSS Varsayılanı:** Java ZK/Netty gerektirmeyen `reactor.dubbo.transport=native` varsayılanı ve `native-static` sunuldu.
- **Güvenlik ve Uyum:** Sınırlı asenkron çağrı takibi ve güvenli JNI sınıf yükleme eklendi; `0.1.0-rc4` ile ABI değişmedi.
