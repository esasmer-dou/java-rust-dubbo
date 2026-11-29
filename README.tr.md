# java-rust-dubbo

[English](README.md) | [Türkçe](README.tr.md)

[![Sürüm](https://img.shields.io/badge/release-0.10.0-blue.svg)](https://github.com/esasmer-dou/java-rust-dubbo/releases/tag/v0.10.0)
[![REST Hattı](https://img.shields.io/badge/rust--java--rest-4.10.1-green.svg)](https://github.com/esasmer-dou/rust-java-rest/releases/tag/v4.10.1)
[![Java](https://img.shields.io/badge/Java-21-orange.svg)](https://adoptium.net/)

**Rust-Java REST servisleri için derleme zamanı istemci üreten hafif Dubbo consumer kütüphanesi.**

Sürecinize Apache Dubbo, Netty, Spring Boot veya ZooKeeper eklemeden, Java 21 REST handler'larınızdan Rust native TCP katmanı üzerinden Dubbo provider çağrıları yapın.

---

## Öne Çıkan Özellikler

- **Derleme zamanı istemci üretimi:** Tipli Dubbo istemcilerini `@NativeDubboClient` ile tanımlayın; sıcak yolda dinamik proxy veya reflection yoktur.
- **Native Rust aktarımı:** Bağlantı havuzu, heartbeat, zaman aşımı ve backpressure Rust tarafında JNI üzerinden çalışır (Dubbo ABI `7`).
- **Kubernetes uyumlu statik keşif:** ZooKeeper kurmadan doğrudan Kubernetes Service DNS adı veya sabit `host:port` listesi kullanın (ZooKeeper isteğe bağlı olarak desteklenir).
- **İki aktarım modu:** Tek çekirdekli düşük RSS pod'lar için `blocking`, yüksek eşzamanlı asenkron RPC'ler için `tokio-demux`.
- **Native JSON yanıt handle'ları:** Provider'dan gelen JSON baytlarını ara Java dizisi oluşturmadan `DubboResponses.replyAsync(...)` ile doğrudan HTTP'ye iletin.

---

## Hızlı Başlangıç (5 Dakika)

### 1. Maven Bağımlılığını Ekleyin

`rust-java-platform-parent` (`4.10.1`) ile önerilen kurulum:

```xml
<dependency>
  <groupId>com.reactor</groupId>
  <artifactId>rust-java-starter-dubbo</artifactId>
</dependency>
```

Veya doğrudan ekleyin:

```xml
<dependency>
  <groupId>com.reactor</groupId>
  <artifactId>java-rust-dubbo</artifactId>
  <version>0.10.0</version>
</dependency>
```

### 2. İstemciyi Tanımlayın

```java
@NativeDubboClient(
    service = CustomerQueryService.class,
    version = "1.0.0"
)
public interface CustomerClients {}
```

### 3. Provider Adresini Yapılandırın (`rust-spring.properties`)

```properties
reactor.runtime.profile=micro-dubbo
reactor.dubbo.transport=native
reactor.dubbo.providers=customer-provider.default.svc.cluster.local:20880
reactor.dubbo.timeout-ms=1000
reactor.dubbo.retries=0
```

### 4. REST Handler İçinden Çağırın

```java
@RestController
public final class CustomerHandler {
    private final CustomerQueryServiceClient client;

    public CustomerHandler(CustomerQueryServiceClient client) {
        this.client = client;
    }

    @GetMapping("/api/customers/{id}")
    public CompletionStage<CustomerSummary> find(@PathVariable("id") long id) {
        return client.findByIdAsync(id);
    }
}
```

---

## Tuning Rehberi

### Profil ve Aktarım Seçimi

| Profil / Aktarım | Hedef Senaryo | Bağlantı / Uç Nokta | Asenkron Worker | Maks. Eşzamanlı |
| --- | --- | ---: | ---: | ---: |
| `micro-dubbo` + `blocking` | `1 CPU / 128 MiB` pod'lar, en düşük RSS | `1` | `1` | `32` |
| `low-rss` + `blocking` | Küçük `2 CPU` servisler | `2` | `2` | `64` |
| `balanced-dubbo` + `tokio-demux` | Çok çekirdekli yüksek eşzamanlı asenkron RPC | `16` | `8` | `512` |
| `throughput` + `tokio-demux` | `4+ CPU` sunucularda maksimum throughput | `32` | `16` | `1024` |

### Reçete 1: Düşük Bellekli Konteyner (`1 CPU / 128 MiB`)

```properties
reactor.runtime.profile=micro-dubbo
reactor.dubbo.transport=native
reactor.dubbo.native-async-transport=blocking
reactor.dubbo.providers=provider-svc:20880
reactor.dubbo.native-connections-per-endpoint=1
reactor.dubbo.native-async-workers=1
reactor.dubbo.max-inflight=32
reactor.dubbo.timeout-ms=800
reactor.dubbo.retries=0
```

### Reçete 2: Yüksek Eşzamanlı Asenkron Consumer (`2–4 CPU`)

```properties
reactor.runtime.profile=balanced-dubbo
reactor.dubbo.transport=native
reactor.dubbo.native-async-transport=tokio-demux
reactor.dubbo.providers=provider-svc:20880
reactor.dubbo.native-connections-per-endpoint=4
reactor.dubbo.native-async-workers=4
reactor.dubbo.native-async-queue-capacity=512
reactor.dubbo.max-inflight=256
reactor.dubbo.timeout-ms=1200
```

> **Asenkron ipucu:** `CompletionStage` devam adımlarını kısa ve bloklamasız tutun. Completion callback içinde kesinlikle `.join()` veya `.get()` çağırmayın; bloklayan işi ayrı bir uygulama executor'ına aktarın.

### Reçete 3: ZooKeeper Keşfi (İsteğe Bağlı)

```properties
reactor.dubbo.transport=native
reactor.dubbo.registry-address=zookeeper://zk-1:2181,zk-2:2181
reactor.dubbo.registry-root=dubbo
reactor.dubbo.registry-check=false
```

---

## Dokümantasyon ve Örnekler

- [Operasyon Rehberi](docs/functional-operations.tr.md) · [Üretim Rehberi](docs/PRODUCTION_GUIDE.md) · [Sürüm Notları (v0.10.0)](docs/RELEASE_NOTES_v0.10.0.tr.md)
- **Çalışır Örnekler:** [rest-sample-dubbo-consumer](https://github.com/esasmer-dou/rest-sample-dubbo-consumer) · [rest-sample-dubbo-provider](https://github.com/esasmer-dou/rest-sample-dubbo-provider)
- **Spring Boot 3 mü kullanıyorsunuz?** [java-rust-dubbo-spring-boot](https://github.com/esasmer-dou/java-rust-dubbo-spring-boot) reposuna bakın.
