# java-rust-dubbo 0.3.1

`java-rust-dubbo` 0.3.1, servis kaydını ve kaynak sahipliğini açık tutarak tekrarlayan provider başlatma kodlarını kaldırır.

- **Yalın Başlatıcılar:** Düşük RSS varsayılanları ve özellik tabanlı kayıt sunan `DubboProviderApplication.run` / `start` geldi.
- **Yapılandırma ve Uyum:** `ModuleContext` üzerinden `DubboApplicationProperties` açıldı; Dubbo ABI 5 ve builder korundu.
