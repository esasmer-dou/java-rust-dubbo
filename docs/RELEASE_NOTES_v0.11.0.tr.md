# java-rust-dubbo 0.11.0

Dubbo serileştirme ve istemci yönlendirme sıcak yollarındaki tahsisleri azaltarak RPS ve bellek verimini artırır.

- **Codec ve Yönlendirme:** Codec serileştirme, istek yazımı ve bekleyen çağrı takibindeki geçici tampon tahsisleri azaltıldı.
- **OpenJ9 ve Uyum:** +%3,89 RPS, -%0,2 p99, -1,22 MiB RSS ve -7,98 MiB tepe bellek doğrulandı; REST 4.11.0 (ABI 7).
