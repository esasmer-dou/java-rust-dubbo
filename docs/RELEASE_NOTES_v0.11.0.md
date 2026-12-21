# java-rust-dubbo 0.11.0

## English

Reduces hot-path allocations across Dubbo serialization and client dispatch to boost RPS and cut memory.

- **Codec & Dispatch:** Cuts temporary buffer/object allocations in serialization, request writing, and call tracking.
- **OpenJ9 & Alignment:** OpenJ9 21: +3.89% RPS, -0.2% p99, -1.22 MiB RSS, -7.98 MiB peak; pairs REST 4.11.0 (ABI 7).

---

## Türkçe

Dubbo serileştirme ve istemci yönlendirme sıcak yollarındaki tahsisleri azaltarak RPS ve bellek verimini artırır.

- **Codec ve Yönlendirme:** Codec serileştirme, istek yazımı ve bekleyen çağrı takibindeki geçici tampon tahsisleri azaltıldı.
- **OpenJ9 ve Uyum:** +%3,89 RPS, -%0,2 p99, -1,22 MiB RSS ve -7,98 MiB tepe bellek doğrulandı; REST 4.11.0 (ABI 7).
