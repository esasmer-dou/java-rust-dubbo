# java-rust-dubbo 0.2.3

## English

`java-rust-dubbo` 0.2.3 simplifies provider database configuration while keeping native Dubbo data-plane behavior intact.

- **Low-RSS Defaults:** Adds low-RSS defaults in `HikariDataSources` and trims primary config to JDBC URL/credentials.
- **ABI Compatibility:** Native ABI and consumer APIs unchanged; 0.2.2 explicit Hikari properties still override.

---

## Türkçe

`java-rust-dubbo` 0.2.3, native Dubbo veri düzlemini değiştirmeden provider tarafındaki veritabanı ayarlarını sadeleştirir.

- **Düşük RSS Varsayılanları:** `HikariDataSources` içine düşük RSS varsayılanları eklendi; ana dosyada JDBC URL ve şifre yeter.
- **ABI Uyumu:** Native ABI ve consumer API'leri değişmedi; 0.2.2'deki açık Hikari ayarları geçerliliğini korur.
