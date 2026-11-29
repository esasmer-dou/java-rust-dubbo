# 0.10.0: Native Provider And Request Writer Updates

[English](RELEASE_NOTES_v0.10.0.md) | [Turkish](RELEASE_NOTES_v0.10.0.tr.md)

Use `com.reactor:java-rust-dubbo:0.10.0` (and the `native-provider` modules at the
same version) with REST/platform `4.10.1`. Dubbo JNI ABI 7 is unchanged.

- Native provider binding, factory and processor updates, with Apache consumer,
  Hessian and native client interoperability tests.
- `NativeRequestWriter` and pending-invocation changes for borrowed request ranges.
- Fix: the `native-static` artifact no longer resolves the optional Hessian codec
  when native invokers load. Invokers now depend only on the codec-free
  `BorrowedRequest` view, which the `native-static` jar includes.
