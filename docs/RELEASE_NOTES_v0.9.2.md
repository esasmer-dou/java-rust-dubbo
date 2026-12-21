# java-rust-dubbo 0.9.2

## English

Refines completion queue slot ownership so callbacks initiating nested RPCs never contend for their own slot.

- **Queue Slot Ownership:** Releases completion slot on dequeue before calling Java while holding body permit for callback.
- **Backpressure & Compat:** Adds distinct queue/worker rejection messages; pairs with REST 4.8.2 (Dubbo ABI 7, Spring 3).

---

## Türkçe

Tamamlama kuyruğu yuva sahipliğini iyileştirerek iç içe RPC başlatan callback'lerin kendi yuvalarıyla yarışmasını önler.

- **Kuyruk Yuva Sahipliği:** Yuva Java çağrılmadan kuyruktan çıkışta bırakılır; yanıt gövdesi izni callback süresince korunur.
- **Geri Basınç Yönetimi:** Kuyruk, worker ve uç nokta için ayrı ret mesajları eklendi; REST 4.8.2 (Dubbo ABI 7) uyumludur.
