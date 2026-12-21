# java-rust-dubbo 0.10.0

## English

Updates native provider integration, borrowed request handling, and `native-static` packaging without Hessian.

- **Provider & Zero-Copy:** Updates provider binding/processor and moves request writing/tracking to borrowed byte ranges.
- **Packaging & Alignment:** Fixes `native-static` loading Hessian codec; aligns 0.10.0 with REST 4.10.1 (Dubbo ABI 7).

---

## Türkçe

Native provider entegrasyonunu, ödünç istek yönetimini ve Hessian bağımlılığını kaldıran `native-static` yapısını günceller.

- **Provider ve I/O:** Native provider binding/processor güncellendi; istek yazımı ve takip ödünç baytlara geçirildi.
- **Paketleme ve Uyum:** `native-static` içinde Hessian yüklenmesi giderildi; REST 4.10.1 ve Dubbo ABI 7 ile uyumludur.
