# java-rust-dubbo 0.9.2

Tamamlama kuyruğu yuva sahipliğini iyileştirerek iç içe RPC başlatan callback'lerin kendi yuvalarıyla yarışmasını önler.

- **Kuyruk Yuva Sahipliği:** Yuva Java çağrılmadan kuyruktan çıkışta bırakılır; yanıt gövdesi izni callback süresince korunur.
- **Geri Basınç Yönetimi:** Kuyruk, worker ve uç nokta için ayrı ret mesajları eklendi; REST 4.8.2 (Dubbo ABI 7) uyumludur.
