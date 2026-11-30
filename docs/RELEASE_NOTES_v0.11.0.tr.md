# 0.11.0: Dubbo Codec ve İstemci Sıcak Yol Optimizasyonları

[English](RELEASE_NOTES_v0.11.0.md) | [Turkish](RELEASE_NOTES_v0.11.0.tr.md)

`com.reactor:java-rust-dubbo:0.11.0` (ve aynı sürümdeki `native-provider` modüllerini)
REST/platform `4.11.0` ile kullanın. Dubbo JNI ABI `7` değişmedi.

## Neler Değişti

- **Dubbo codec ve istek çerçeveleme (`O-01`):** `NativeDubboCodec` ve `NativeRequestWriter`
  sıcak yollarındaki geçici tampon ve nesne tahsisleri azaltıldı.
- **İstemci çağrı yönlendirmesi (`O-02`):** `NativeDubboMethodInvoker` ve bekleyen çağrı
  takibindeki istek başı maliyet düşürüldü.

## Ölçümler

EmaTech eşzamanlı eşli A/B kapısı ile doğrulandı (`faz1a-dubbo-c16`, OpenJ9 21 yerel JIT,
0 hata):

- **RPS:** **+%3,89**
- **p99:** **-%0,2**
- **Bellek:** steady RSS **-1,22 MiB**, ölçüm tepe RSS **-7,98 MiB**
