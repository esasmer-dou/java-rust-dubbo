# java-rust-dubbo 0.2.2

`java-rust-dubbo` 0.2.2, mevcut native Dubbo davranışını koruyarak yalın Java Dubbo provider'ları için JDBC yardımcıları ekler.

- **JDBC Yardımcıları:** Açık SQL ve satır eşlemeli `JdbcRepository` ile isteğe bağlı `HikariDataSources` (`sample.db.*`) geldi.
- **ABI Uyumu:** Native ABI, consumer API'leri ve yanıt handle yolları değişmedi; 0.2.1 doğrudan yükseltilebilir.
