# 0.10.0: Native Provider Ve İstek Yazıcı Güncellemeleri

[English](RELEASE_NOTES_v0.10.0.md) | [Turkish](RELEASE_NOTES_v0.10.0.tr.md)

`com.reactor:java-rust-dubbo:0.10.0` (ve aynı sürümdeki `native-provider` modüllerini)
REST/platform `4.10.1` ile kullanın. Dubbo JNI ABI 7 değişmedi.

- Native provider binding, factory ve processor güncellemeleri; Apache consumer,
  Hessian ve native client uyumluluk testleriyle.
- Ödünç alınan istek aralıkları için `NativeRequestWriter` ve bekleyen çağrı değişiklikleri.
- Düzeltme: `native-static` artefaktı, native invoker'lar yüklenirken isteğe bağlı
  Hessian codec'ini artık çözmeye çalışmaz. Invoker'lar yalnız codec içermeyen
  `BorrowedRequest` görünümüne bağlıdır; bu sınıf `native-static` jar'ına dahildir.
