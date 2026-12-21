# java-rust-dubbo 0.8.0

Asenkron callback kaynak kullanımını iyileştirir, provider için düşük RSS ayarı ekler ve REST 4.7.0 ile hizalanır.

- **Sınırlı Callback:** Blocking ve Tokio-demux yollarında worker bağlantısını yeniden kullanır; JNI frame temizler.
- **RSS ve JDBC:** Netty parça boyutu sınırlandı, thread tampon tutma kalktı, `rust-java-jdbc:4.7.0` eklendi.
- **Doğrulama ve Uyum:** Linux c64 testini 0 hatayla geçti (-%1,814 RPS, +%8,52 p99, +0,083 MiB RSS); ABI 7 korundu.
