# java-rust-dubbo

[English](README.md) | [Türkçe](README.tr.md)

## 0.9.2 İle Başlayın

Sınırlı Tokio I/O havuzu ile Java tamamlama havuzu ayrıldı. Sabit bütçe içinde metadata kodlaması yeniden kullanılır. İstek argümanları ve yanıtlar cachelenmez. Ayrı native-provider modülleri deneysel kalır; varsayılan provider değildir.

[Kullanım rehberi](docs/functional-operations.tr.md) · [Sürüm notları](docs/RELEASE_NOTES_v0.9.2.tr.md)

Yeni kullanım rehberi: [Açık ve sınırlı işlemler](docs/functional-operations.tr.md).

### Completion Kuyruğu Sahipliği (0.9.2)

Yeni native runtime, `tokio-demux` tamamlama kuyruğundaki izni worker sonucu
kuyruktan alınca, Java çağrısından önce bırakır. Yanıt belleğini sınırlayan izin
ise callback dönene kadar tutulur. Devam işi yeni bir RPC başlatınca, artık
kuyrukta olmayan kendi sonucunun izni yüzünden reddedilmez. Yanıt belleği
sınırlı kalır. Kuyruk boyutu, timeout, varsayılan transport ve ABI değişmez.

Native ret mesajları dolan kuyruğu ayırır: completion, async worker veya endpoint
istek kuyruğu. Client inflight sınırının mesajı ayrıdır. Dolu kuyruk yine yeni işi
reddeder. Bu mesaj tek başına provider'ın kapalı olduğunu göstermez. Dışarıya
dönen HTTP hata mesajını uygulama sadeleştirmeye devam eder. `blocking` transport,
Tokio completion kuyruğunu kullanmaz; bu zamanlama değişikliği ona uygulanmaz.

Tamamlama devam işlerini kısa tutun; thread'i bekletmeyin. Sonraki RPC'yi başlatıp
onun stage sonucunu dönebilirsiniz. Bu devam işi içinde `join()` veya `get()`
çağırırsanız, yeni sonucu tamamlayacak worker'ların tümü o sonucu bekler hale
gelebilir. Bekleyen business işini uygulamaya ait ayrı ve sınırlı bir executor'a
taşıyın. Ortak thread havuzunu kullanmayın; sorunu kuyruk büyüterek gizlemeyin.

Dubbo `0.9.2` ile REST/platform `4.8.2` kullanın. Bu düzeltme eşleşen native
pakette bulunur. Eski pakete elle SO/DLL kopyalamayın.

### Ayrı Async Completion Havuzu (0.9.0)

`tokio-demux`, I/O worker sayısını kullanılabilir CPU bütçesi ve
ayarlanan worker üst sınırıyla sınırlar. Java tamamlama işleri ayrı ve sınırlı
bir native havuzda çalışır. Bu havuz ayarlanan worker sayısını korur. Örneğin
iki worker ayarı ve tek CPU ile bir I/O thread'i **ve iki completion thread'i**
kullanılır. Birden fazla CPU varsa iki I/O worker'ı da kullanılabilir.
Yalnız completion thread'leri JVM'e bağlanır.
Java executor'ı veya Hyper worker'ı kullanılmaz. Blocking transport değişmez.
`tokio-demux` seçilmezse bu async havuzlar oluşturulmaz. Seçilirse sınırlı
tamamlama havuzu ilk iş çağrısı beklenmeden başlatılır.

Tokio client hazır dönmeden completion thread'leri JVM'e bağlanır. Thread
başlangıcı ve iki sabit JSON metadata String'i ilk RPC'ye bırakılmaz. Bunun için
provider'a deneme amaçlı bir iş çağrısı yapılmaz.

Henüz yayımlanmayan kaynak değişikliği: Gerçek RPC deadline'ını yine Rust uygular. Java tarafındaki kayıp callback
koruması, her çağrı için ayrı timer ve temizleme callback'i oluşturmaz. Bekleyen
çağrılar ortak bir denetimle izlenir. JDK'nın gecikmeli tamamlama olanağı kullanılır;
yeni Java executor'ı açılmaz. Mevcut bir saniyelik ek koruma süresi korunur.
Kontrol aralığı en fazla 50 ms ek hassasiyet farkı oluşturur. Gerçek RPC timeout'u
artırılmaz. Son istemci kapatılıp bekleyen çağrılar temizlendiğinde denetim durur.
Uygulama kapanırken consumer'ı kapatın. Açık fakat boşta olan consumer, ortak hafif
denetimi sürdürür; saniyede yaklaşık 20 kontrol yapılır. Her RPC için yeni
zamanlayıcı oluşturulmaz. Bu kaynak değişikliği bütün RPS/p99/tepe RSS
karşılaştırmalarını henüz geçmedi; yayımlanmış paketin bir özelliği değildir.

Kuyrukta yer, RPC gönderilmeden ayrılır. Sonuç kuyruktan alınınca bu yer bırakılır.
Yanıt belleği izni ise Java devam işi bitene kadar korunur. Yanıt
gövdesi sınırı hem kuyruktaki hem çalıştırılan cevapları kapsar. Yavaş bir devam
işi, sınırsız yanıt birikmesine yol açmaz. Gönderilmiş iş çağrısı tekrarlanmaz.
Ek native thread'ler ayarladığınız native stack boyutunu kullanır. Bu özellik
maliyetsiz değildir; her iş yükü için RSS/p99 garantisi vermez. Aynı sürümün Java
ve native dosyalarını kullanın. Dubbo ABI 7 ve servis annotation'ları değişmez.

Henüz yayımlanmamış deneysel provider çalışması
[açık seçimli ortak motor adaptöründe](native-provider/README.tr.md)
([English](native-provider/README.md)) ayrıdır. Varsayılan provider değildir;
ortak JNI native motorunu kullanır, `rust-spring` içinde acceptor uygulamaz.
Güncel kaynak; bağlantı, yanıt, taşınan bayt ve parser işi için sınır uygular.
Linux işlev testleri generated codec'leri ve gerçek blocking/Tokio-demux consumer
çağrılarını kapsar. Bu kontroller, bütün platformların kabulü veya RSS/RPS
iyileşmesinin kanıtı değildir.
Parser politikası ve koleksiyon belleği düzeltmeleri yayımlanmış paketlerde yoktur.
Java ve native dosyaları birlikte yayımlanmalıdır; yalnız native dosyasını
değiştirmeyin. Factory gerekli kabul sınırlarını ve parser metriklerini denetler.
Bu yetenekleri sunmayan eski dosyaları başlangıçta reddeder.

[![Sürüm](https://img.shields.io/badge/sürüm-0.9.2-blue.svg)](https://github.com/esasmer-dou/java-rust-dubbo/releases/tag/v0.9.2)
[![REST çizgisi](https://img.shields.io/badge/rust--java--rest-4.8.2-green.svg)](https://github.com/esasmer-dou/rust-java-rest/releases/tag/v4.8.2)

`java-rust-dubbo`, Java/Rust REST framework içinde Dubbo provider çağırmak için hazırlanmış küçük ve kontrollü bir consumer kütüphanesidir.

Kullanım modeli basittir:

- REST handler, service ve component kodunuz Java'da kalır.
- HTTP server ve native I/O tarafı Rust Hyper ile devam eder.
- Java servisiniz Dubbo provider'a bu kütüphane üzerinden çağrı yapar.
- İsterseniz Dubbo TCP data-plane Rust tarafında çalışır; böylece consumer JVM daha küçük kalır.
- ZooKeeper, Netty ve resmi Dubbo client stack varsayılan olarak zorunlu değildir.

Güncel uyumlu sürüm çizgisi `java-rust-dubbo:0.9.2` ve `rust-java-rest:4.8.2` şeklindedir. Birden
fazla Dubbo interface'i tek bir deklaratif client seti içinde tanımlayabilirsiniz. Generated client
bean'leri aynı bounded transport lifecycle'ı paylaşır. Provider restart güvenliği ve yalnız seçilen
`blocking` veya `tokio-demux` transport kaynaklarının açılması davranışı korunur.

## Buradan Başlayın

| İhtiyacınız | Başlangıç |
| --- | --- |
| Kubernetes Service DNS arkasında en düşük RSS consumer | Generated client, native static discovery ve `tokio-demux` |
| Resmi Dubbo data plane olmadan ZooKeeper discovery | Generated client, ZooKeeper discovery ve native transport |
| Tam Dubbo governance ve compatibility | Daha büyük JVM yüzeyini kabul ederek official mode |

Çalışan consumer/provider çifti için
[`rest-sample-dubbo-consumer`](https://github.com/esasmer-dou/rest-sample-dubbo-consumer) ve
[`rest-sample-dubbo-provider`](https://github.com/esasmer-dou/rest-sample-dubbo-provider)
projelerini kullanın.

## İçindekiler

- [Beş dakikada karar](#beş-dakikada-karar-verin)
- [Maven dependency](#maven)
- [Kullanılacak API sınırı](#kullanılacak-api-sınırı)
- [Generated client başlangıcı](#hızlı-başlangıç)
- [Property referansı](#property-referansı)
- [Başlangıç profilleri](#başlangıç-profilleri)
- [Native ve official mode](#native-mode-ve-official-mode-farkı)
- [Native mode sınırları](#şu-an-bilerek-kapsam-dışı-bırakılanlar)
- [Derleme ve artifact'ler](#derleme)

## Beş Dakikada Karar Verin

| Ortamınız | Seçim | JVM'e eklenen yüzey |
| --- | --- | --- |
| Kubernetes Service DNS veya bilinen provider adresi | Native static discovery | Resmi Dubbo, Netty ve ZooKeeper client runtime yok |
| Provider listesi ZooKeeper'dan izlenmek zorunda | Native transport ve ZooKeeper discovery | ZooKeeper client yüklenir; resmi Dubbo data plane yine kullanılmaz |
| Full Dubbo governance zorunlu | Official mode | Full Dubbo/Netty runtime ve daha büyük thread/class yüzeyi |

En küçük production consumer için `rust-java-starter-dubbo`, generated client, static Service DNS,
`tokio-demux` ve bounded route admission ile başlayın. Business kararı ve typed interface Java'da
kalır. Generated client; dynamic proxy ve tekrar eden method-plan maliyetini kaldırır.

Yalnız provider'ın birden fazla replica'sı olduğu için ZooKeeper açmayın. Kubernetes Service, tek ve
kararlı DNS adını replica'lar arasında load balance edebilir. Registry davranışı, provider metadata
veya platformlar arası discovery gerçekten gerekiyorsa ZooKeeper kullanın.

## İstek Akışı

```mermaid
flowchart LR
    HTTP["HTTP client"] --> RH["Rust Hyper"]
    RH --> J["Java handler ve service"]
    J --> C["Generated Dubbo client"]
    C --> NT["Sınırlı Rust Dubbo transport"]
    NT --> P["Dubbo provider"]
```

Service kontratı, validation, iş kararı ve response seçimi Java'da kalır. Sınırlı client transport,
connection reuse, timeout ve isteğe bağlı native response handle Rust tarafından yönetilir. Static
discovery tek provider pod anlamına gelmez. Adres, birden fazla replica'yı yöneten Kubernetes
Service olabilir.

Bu kütüphane, "dependency ekleyince her şeyi otomatik yapsın" yaklaşımından bilinçli olarak uzak durur. Kurulum açık ve kontrollüdür. Bunun nedeni memory, thread ve latency davranışını üretim ortamında daha öngörülebilir yönetmektir.

## Ne Zaman Kullanılır?

Şu durumlarda uygundur:

- Java/Rust REST uygulamanızın Dubbo provider çağırması gerekiyorsa.
- Spring Boot starter veya full Dubbo client stack'i REST process içine almak istemiyorsanız.
- Kubernetes içinde provider adreslerini Service DNS, config veya sidecar-generated provider list ile verebiliyorsanız.
- Provider JSON veya binary body'yi hazır `byte[]` olarak döndürebiliyorsa.
- Düşük RSS, düşük allocation ve kontrollü backpressure önemliyse.

Şu durumlarda resmi Dubbo stack daha doğru olabilir:

- Dubbo config-center, metadata-center veya router/governance kurallarına ihtiyacınız varsa.
- Callback, generic invocation, Triple, REST protocol veya full filter-chain davranışı gerekiyorsa.
- Consumer registration ve tüm resmi Dubbo uyumluluğu zorunluysa.

## Maven

```xml
<dependency>
  <groupId>com.reactor</groupId>
  <artifactId>java-rust-dubbo</artifactId>
  <version>0.9.2</version>
</dependency>
```

Bu artifact Maven Central'da değil, GitHub Packages üzerinde yayınlanır. Repo veya package private ise sadece dependency eklemek yeterli değildir. Consumer projenin GitHub Packages Maven repository'sini tanımlaması ve GitHub token ile kimlik doğrulaması yapması gerekir.

Consumer projenin `pom.xml` dosyasına repository ekleyin:

```xml
<repositories>
  <repository>
    <id>github</id>
    <name>GitHub Packages</name>
    <url>https://maven.pkg.github.com/esasmer-dou/java-rust-dubbo</url>
  </repository>
</repositories>
```

Consumer makinede `~/.m2/settings.xml` içine Maven kimlik bilgisini ekleyin. Buradaki `<id>`, `pom.xml` içindeki repository id ile aynı olmalıdır:

```xml
<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://maven.apache.org/SETTINGS/1.0.0 https://maven.apache.org/xsd/settings-1.0.0.xsd">
  <servers>
    <server>
      <id>github</id>
      <username>YOUR_GITHUB_USERNAME</username>
      <password>${env.GITHUB_PACKAGES_TOKEN}</password>
    </server>
  </servers>
</settings>
```

Token classic GitHub PAT olmalı ve `read:packages` scope'u taşımalıdır. Package private ise token'ın ilgili private repo'ya erişimi de olmalıdır; pratikte çoğu kurulumda `repo` scope'u da gerekir. Organization SSO kullanıyorsa token organization için authorize edilmelidir. Token'ı `pom.xml` içine yazmayın.

Arkadaşınız repo'yu okuyabildiği halde Maven `401` veya `404` alıyorsa GitHub package yetkilerini kontrol edin. Package ya `esasmer-dou/java-rust-dubbo` reposundaki erişim ayarlarını miras almalı ya da arkadaşınıza veya takımına package üzerinde en az `Read` yetkisi verilmelidir.

Native modda bu dependency küçük tutulur. Uygulamanıza ZooKeeper, Netty, Hessian Lite veya resmi Dubbo client stack otomatik olarak taşınmaz.

En küçük static-provider native kurulum için full JAR yerine `native-static` classifier kullanabilirsiniz:

```xml
<dependency>
  <groupId>com.reactor</groupId>
  <artifactId>java-rust-dubbo</artifactId>
  <version>0.9.2</version>
  <classifier>native-static</classifier>
</dependency>
```

Bu classifier'ı sadece şu koşullarda kullanın:

- `reactor.dubbo.transport=native` kullanıyorsunuz.
- `reactor.dubbo.providers=host:port,...` dolu.
- Yoğun kullanılan Dubbo metodunuz no-arg `byte[]` dönen low-overhead path.
- Consumer tarafında Java ZooKeeper discovery, official Dubbo mode veya Java Hessian argument encode/decode gerekmiyor.

ZooKeeper discovery, argümanlı Dubbo metotları, DTO decode, official Dubbo uyumluluğu veya full governance gerekiyorsa classifier kullanmayın. Normal dependency bu compatibility path'leri korur.

Native modun çalışması için Java/Rust framework native library de yüklü olmalıdır. `rust-java-rest` içinde bu native library framework tarafından yüklenir. Standalone testlerde `rust_hyper` kütüphanesini `java.library.path` ile görünür hale getirmek gerekir.

Native Dubbo transport, Dubbo native ABI `7` gerektirir. Güncel uyumlu kaynak runtime'ı REST ABI
`29`, Redis ABI `6` ve Glowroot ABI `6` kullanır. Bu rehberde gösterilen yayınlanmış Maven sürümü
`rust-java-rest:4.8.2` değeridir. Aynı koordineli ABI hattında paketlenen native artifact'i kullanın.
Framework startup sırasında paketlenen kaynak revision ve platform hash bilgisini doğrular.
`NativeDubboBridge` de ilk native client oluşturulmadan önce Dubbo ABI kontrolü yapar. Eski framework
release'inden alınan DLL/SO dosyasını yeni image içine kopyalamayın.

## Kullanılacak API Sınırı

Uygulama kodunda `com.reactor.rust.dubbo`, `com.reactor.rust.dubbo.config`,
`com.reactor.rust.dubbo.support` ve `com.reactor.rust.dubbo.provider` altındaki public sınıfları
kullanın.

Sık kullanılan consumer sınıfları:

- `DubboConsumerConfig`
- `DubboReferenceSpec`
- `NativeDubboConsumerClient`
- `NativeDubboConsumers`
- `NativeDubboMethodInvoker`
- `DubboConsumerSupport`
- Yalnızca derlemede kullanılan `codegen` classifier içindeki `com.reactor.rust.dubbo.codegen.GenerateNativeDubboClient`

Sık kullanılan provider sınıfları:

- `DubboApplicationProperties`
- `DubboProviderApplication`
- `DubboProviderRuntimeTuning`
- `DubboProviderSupport`
- `DubboServiceBinding`
- `PlainDubboProvider`
- `ZookeeperDubboProviderRegistration`
- `com.reactor.rust.dubbo.provider.jdbc.JdbcRepository`
- `com.reactor.rust.dubbo.provider.jdbc.HikariDataSources`

`com.reactor.rust.dubbo.internal.*` altındaki sınıflar kütüphanenin iç uygulama detaylarıdır. Bu paketler sorumluluklarına göre ayrılmıştır:

- `internal.nativeclient`: native Dubbo transport reference, codec, descriptor ve native provider watcher.
- `internal.direct`: opsiyonel resmi Dubbo direct invoker yolu.
- `internal.registry`: ZooKeeper provider discovery ve Dubbo URL yardımcıları.
- `internal.runtime`: Dubbo runtime modeli ve low-RSS Netty tuning.
- `internal.util`: küçük runtime yardımcıları.

Servis kodunuzda `internal.*` import etmeyin. Bu paketler minor veya patch sürümler arasında değişebilir. Source compatibility garantisi yalnızca yukarıdaki public API için verilir.

## Deklaratif Consumer ve Provider Yardımcıları

`DubboConsumerSupport` ve `DubboProviderApplication` tekrar eden config ve lifecycle kodunu azaltır.
Bu sınıflar business servisleri otomatik keşfetmez. Config aktif runtime yüzeyini seçer. Export
edilecek her provider interface'i ve kullanılacak her consumer adapter'ı kodda açık kalır.

Önerilen consumer örneği:

```java
@GenerateNativeDubboClient(
        service = CatalogService.class,
        generatedName = "CatalogClient",
        retryReads = true,
        retryProperty = "catalog.read-retry-on-io-error",
        exposeMetrics = true)
final class CatalogClientDefinition {
    private CatalogClientDefinition() {}
}
```

Annotation processor, `CatalogClient.create(client, support)` metodunu ve Dubbo interface'indeki her
metot için doğrudan bir async metot üretir. Desteklenen `byte[]` imzaları için ayrıca
`...NativeJsonAsync()` metodu oluşur. Aşağıdaki imza tablosuna bakın. Bu yol yanıt gövdesini
Rust belleğinde tutabilir. Metot descriptor'ları,
dönüş tipleri, group, version, retry politikası ve metrics erişimi build sırasında sabitlenir. Üretilen
wrapper dinamik proxy yolunu kullanmaz. `NativeDubboConsumerClient`, Java interface'indeki `Method`
nesnelerini client oluşturulurken bir kez çözer. Request sırasında proxy dispatch, metot adına göre
arama veya reflection çalışmaz.

Provider örneği:

```java
public final class CatalogProviderApplication {
    public static void main(String[] args) throws Exception {
        DubboProviderApplication.run(
                "provider.properties",
                "catalog-provider",
                CatalogProviderModule.INSTANCE);
    }
}
```

Named module yalnızca açık kaynak ve servis planını taşır:

```java
public void configure(DubboProviderApplication.ModuleContext context) {
    CatalogRepository repository = context.manage(
            CatalogRepository.fromProperties(context.properties()));
    context.services(
            service(CatalogService.class, new CatalogServiceImpl(repository)),
            service(CustomerQueryService.class, new CustomerQueryServiceImpl(repository)));
}
```

Uygulama servisi ve kaynağı tanımlar. Library; export, registry kaydı, başlangıç hatasında geri alma,
low-RSS provider varsayılanları, shutdown hook ve kaynakları ters sırada kapatma işlerini yönetir.
Builder, yalnızca standart dışı embedded lifecycle ihtiyacı için kullanılmalıdır.

Deklaratif provider ayrıca sınırlı bir Dubbo/Netty executor kullanır. Aşağıdaki property'ler server
başlamadan önce export edilen Dubbo URL'sine yazılır:

```properties
dubbo.provider.executor.thread-pool=eager
dubbo.provider.executor.core-threads=1
dubbo.provider.executor.max-threads=8
dubbo.provider.executor.queue-capacity=16
dubbo.provider.executor.idle-timeout-ms=30000
dubbo.provider.executor.io-threads=1
```

Bu ayarlar küçük podlarda Dubbo'nun varsayılan `200` handler-thread üst sınırını kullanmayı önler.
Sınırlı olmadığı için `cached` kabul edilmez. Altı parametreli `ProviderConfig` constructor'ını
doğrudan kullanan eski kod Dubbo varsayılanlarını korur. `DubboProviderSupport` ve
`DubboProviderApplication` ise yukarıdaki sınırlı ayarları uygular. Thread, RSS, p99 ve reject
ölçümü olmadan değerleri artırmayın.

BEST: Servis listesini açık tutun. Sadece tekrar eden lifecycle kodunu helper sınıflara taşıyın.
ANTI-PATTERN: Classpath'teki her interface'i otomatik export eden gizli scanner eklemeyin.

`DubboServiceBinding.service(...)` yalnızca startup metadata'sıdır. Implementation'ın interface ile
uyumunu doğrular ve Dubbo başlamadan önce açık servis listesini kaydeder. Provider çağrısına ek wrapper,
lookup, allocation veya dispatch katmanı eklemez.

Provider tarafındaki DB yardımcıları opsiyoneldir. Plain Dubbo provider aynı sample provider gibi
düşük boilerplate JDBC/Hikari lifecycle kalıbı istiyorsa kullanılmalıdır. Bu sınıflar SQL üretmez ve
row mapping'i otomatik tahmin etmez. SQL, index, row mapping, transaction sınırı ve write idempotency
kararı provider uygulamasında kalır. Hikari pool tuning key'leri küçük default değerlerle gelir; bu
yüzden provider başlangıçta sadece JDBC URL, driver, username ve password ile ayağa kalkabilir.

## Hızlı Başlangıç

Bu bölüm, bir Java/Rust REST uygulamasını adım adım Dubbo consumer haline getirir.

### 1. Bağımlılığı Ekleyin

Yukarıdaki Maven dependency'yi uygulamanızın `pom.xml` dosyasına ekleyin.

Private GitHub package'tan çekiyorsanız Maven bölümündeki GitHub Packages repository tanımını ve `~/.m2/settings.xml` kimlik bilgisini de ekleyin. Sadece dependency eklemek yeterli değildir, çünkü bu artifact Maven Central'da yoktur.

Dubbo Spring Boot starter eklemeniz gerekmez. Bu kütüphane framework içinde açık bean/config mantığıyla kullanılır.

### 2. Temel Property'leri Ekleyin

En düşük RSS için native transport ve static provider listesi ile başlayın:

```properties
reactor.dubbo.transport=native
reactor.dubbo.runtime-profile=micro-dubbo
reactor.dubbo.providers=catalog-provider:20880
reactor.dubbo.timeout-ms=800
reactor.dubbo.retries=0
reactor.dubbo.max-inflight=32
reactor.dubbo.max-response-bytes=8388608
reactor.dubbo.native-connections-per-endpoint=1
reactor.dubbo.native-max-idle-connections-per-endpoint=1
reactor.dubbo.native-idle-connection-ttl-ms=30000
reactor.dubbo.native-async-workers=1
reactor.dubbo.native-async-queue-capacity=32
```

Bu ayarların anlamı:

- `transport=native`: Dubbo TCP çağrısını Rust native data-plane yapar.
- `runtime-profile=micro-dubbo`: Worker, queue ve fallback ayarlarını düşük RSS için dar tutar.
- `providers=host:port`: `NativeDubboConsumerClient` hangi provider'a gideceğini bilir. Bu alan doluysa düşük-RSS native path Java ZooKeeper client başlatmaz.
- `retries=0`: Gizli retry yapılmaz. Latency daha öngörülebilir olur.
- `max-inflight`: Aynı anda kaç Dubbo çağrısının devam edebileceğini sınırlar.
- `native-async-queue-capacity`: Queue büyümesini sınırlar. Queue dolarsa kontrollü hata dönülür; memory şişirilmez.

### 3. Provider Interface'ini Tanımlayın

Provider hangi Java interface'i export ediyorsa consumer tarafında aynı interface adını ve metot imzasını kullanın.

Mevcut en hızlı native path için provider'ın no-arg `byte[]` dönmesi idealdir:

```java
package com.example.catalog;

public interface CatalogProviderApi {
    byte[] nestedCatalogJson();
}
```

Bu `byte[]` JSON olabilir. En düşük heap yolu için response'u `invokeNativeJsonResponseAsync()` ile native handle olarak alıp `RawResponse.nativeResponse(handle.nativeId())` ile döndürün. Java handler response bytes'ını gerçekten okuyacaksa `invokeAsync()` + `RawResponse.json(...)` yolu hâlâ desteklenir.

Request body zaten JSON bytes ise command/read-with-parameter route'ları için native path şu düşük-overhead imzaları da destekler:

```java
public interface CustomerCommandApi {
    byte[] createCustomer(byte[] commandJson);

    byte[] patchCustomer(long customerId, byte[] commandJson);
}
```

Bu imzaları `invokeNativeJsonResponseAsync(byte[])` veya
`invokeNativeJsonResponseAsync(long, byte[])` ile çağırdığınızda argümanları Rust
kodlar. Yanıt gövdesi native bellekte kalır. Normal `invokeAsync(...)` çağrıları bu
argümanlar için mevcut Java codec yolunu kullanmaya devam eder. Consumer alanları
okuyacaksa tipli record veya list metotlarını kullanın.

**Henüz yayımlanmayan düzeltme: null ve boş binary argüman.** Native argüman yolu
artık `null` ile `new byte[0]` ayrımını korur. Provider ilk değeri Hessian null,
ikincisini boş binary olarak alır. Bu kural yukarıdaki iki imza ve yeniden
kullanılan istek şablonları için geçerlidir. Java doğrulaması ve eksik veriye
provider'ın vereceği yanıt uygulamanızın sorumluluğunda kalır.

REST JSON pass-through için mümkünse yeni native HTTP response handle yolunu tercih edin:

```java
public CompletableFuture<ResponseEntity<RawResponse>> catalog() {
    return invoker.invokeNativeJsonResponseAsync()
            .thenApply(handle -> ResponseEntity.ok(RawResponse.nativeResponse(handle.nativeId())));
}
```

Bu akışta provider JSON body Java heap'e `byte[]` olarak alınmaz; Rust native tarafta tutulur ve Java tarafına sadece küçük bir response id gelir. Java handler response'u inceleyecek, dönüştürecek, validate edecek veya loglayacaksa eski `invokeAsync().thenApply(bytes -> RawResponse.json(bytes))` yolu hâlâ doğru ve desteklenen yoldur.

`0.9.0` sürümünde çağrı iptal edilirse, süresi dolarsa veya
client kapanırsa geç gelen native yanıt kabul edilmez. Mevcut ABI 7 hata yolu bu
yanıtın native belleğini hemen bırakır. Yeni worker veya temizleme kuyruğu
eklenmez. Handler API'si değişmez.
Burada yanıtın bellek sahipliği bırakılır. Native allocator boşalan sayfaları bir
süre tutabilir. İstek yolunda allocator trim çalışmaz; RSS'in hemen düşmesi garanti edilmez.

### 4. Native Client'i Build Sırasında Üretin (Önerilen Yol)

Küçük build-only classifier'ı consumer uygulamasına ekleyin. `provided` scope, processor sınıflarının
runtime dependency yüzeyine girmesini önler:

```xml
<dependency>
  <groupId>com.reactor</groupId>
  <artifactId>java-rust-dubbo</artifactId>
  <version>0.9.2</version>
  <classifier>codegen</classifier>
  <scope>provided</scope>
</dependency>
```

Build-only classifier'ı `annotationProcessorPaths` içine ekleyin:

```xml
<annotationProcessorPaths>
  <path>
    <groupId>com.reactor</groupId>
    <artifactId>java-rust-dubbo</artifactId>
    <version>0.9.2</version>
    <classifier>codegen</classifier>
  </path>
</annotationProcessorPaths>
```

Codegen JAR processor'ı otomatik bulur. Processor sınıfları ve service metadata production JAR'a
girmez.

Kontratı bir kez tanımlayın:

```java
@EnableNativeDubboClients(discoveryProperty = "app.dubbo.discovery")
@GenerateNativeDubboClient(
        service = CatalogProviderApi.class,
        generatedName = "CatalogClient",
        retryReads = true,
        retryProperty = "catalog.read-retry-on-io-error",
        exposeMetrics = true,
        group = "catalog",
        version = "1.0.0")
@GenerateNativeDubboClient(
        service = CustomerProviderApi.class,
        generatedName = "CustomerClient",
        enabledProperty = "sample.consumer.surface",
        havingValue = "full",
        matchIfMissing = true)
final class DubboClients {
    private DubboClients() {}
}
```

Generated client'i handler constructor'ına alın:

```java
@RestController("/api/v1/catalog")
final class CatalogHandler {
    private final CatalogClient catalog;

    CatalogHandler(CatalogClient catalog) {
        this.catalog = catalog;
    }
}
```

`@EnableNativeDubboClients`, tek bir bounded transport lifecycle ve her interface için bir client bean
üretir. `@GenerateNativeDubboClient` annotation'ını tekrarlamak, interface başına yeni transport
oluşturmaz.
Bu annotation'ı en az bir `@GenerateNativeDubboClient` tanımıyla birlikte kullanın. Client kontratı
yoksa veya generated configuration adı geçerli bir Java identifier değilse build açık bir hata ile
durur.

`enabledProperty`, `havingValue` ve `matchIfMissing`, client bean'inin başlangıçta kaydedilip
kaydedilmeyeceğini belirler. Generated bean metodu, kendisini kullanan handler ile aynı framework
koşulunu taşır. Kapalı client oluşturulmaz ve her RPC çağrısına yeni bir branch eklenmez. Aynı
component hem açık hem kapalı modda çalışmak zorundaysa client'ı `Optional<T>` olarak alın.

En küçük sabit-provider artifact'i için transport sınırını açıkça belirtin:

```java
@EnableNativeDubboClients(
        discoveryProperty = "sample.dubbo.discovery",
        staticOnly = true)
@GenerateNativeDubboClient(
        service = CatalogProviderApi.class,
        generatedName = "CatalogClient")
final class NativeStaticClients {}
```

`staticOnly=true`, ZooKeeper discovery seçilirse uygulamayı başlangıçta durdurur. Bu seçeneği
`native-static` classifier ve full-Dubbo ile ZooKeeper kaynaklarını fiziksel olarak dışarıda bırakan
bir Maven profile'ıyla birlikte kullanın. Runtime property tek bir genel artifact için yararlıdır.
Ancak kullanılmayan sınıfları o artifact'ten çıkaramaz.

Üretilen sınıfta `nestedCatalogJsonAsync()` gibi doğrudan metotlar bulunur. Desteklenen imzalarda
`nestedCatalogJsonNativeJsonAsync()` metodu da oluşur. Bu metot `NativeResponseHandle` döner. REST
endpoint yalnızca provider JSON'unu iletiyorsa body Java heap üzerinde `byte[]` olarak oluşmaz.

| Dubbo metot imzası | Üretilen async API |
| --- | --- |
| `byte[] read()` | `readAsync()` ve `readNativeJsonAsync()` |
| `byte[] read(byte[] request)` | İki API de oluşur; istek Rust'ta kodlanır |
| `byte[] update(long id, byte[] request)` | İki API de oluşur; istek Rust'ta kodlanır |
| `byte[] find(int id)` | İki API de oluşur; `int` Rust'ta kodlanır (henüz yayımlanmadı) |
| `byte[] find(long id)` | İki API de oluşur; `long` Rust'ta kodlanır (henüz yayımlanmadı) |
| `byte[] filter(boolean enabled)` | İki API de oluşur; boolean Rust'ta kodlanır (henüz yayımlanmadı) |
| Desteklenen record veya `List<Record>` dönüşü | İki API de oluşur; native yardımcı Hessian yanıtını Rust'ta JSON'a çevirir (henüz yayımlanmadı) |
| Desteklenen record/liste parametreleri; JSON `byte[]` veya desteklenen tipli dönüş | İki API de oluşur; generated erişim kodu parametreleri paketler, Rust Hessian kodlar (henüz yayımlanmadı) |
| Diğer dönüş tipleri | Normal `...Async()`; Java Hessian codec kullanılır |

Primitive hızlı yol, metotta tanımlanan tam `int`, `long` veya `boolean` imzasını kullanır.
`int`, `long` yerine geçirilmez. `short` başka bir tipe dönüştürülmez. Kutulanmış `Long`,
primitive overload yerine aşağıda anlatılan generated şema yolunu kullanır.
Normal tipli API kullanılmaya devam eder.
`byte[]` dönen metotta native yardımcıyı, provider zaten JSON içerikli veri döndürüyorsa kullanın.
Generator rastgele ikili veriyi JSON'a dönüştürmez. Aşağıdaki record yolu ise üretilen şemayı
kullanır. Bu seçim her istekte değil, derleme sırasında yapılır.

Tek primitive parametre alan üç yeni yardımcı henüz yayımlanmadı. Yeni Java paketi ile yeniden
üretilmiş native dosya birlikte kullanılmalıdır. Eski Dubbo ABI 7 dosyası, yeni JNI export'unu
içermez. Yeni generated client ile eski native dosyayı birleştirmeyin.

Provider sözleşmeniz `byte[] customerJson(long id)` ise JSON'u Java DTO'suna çevirmeden iletin:

```java
import com.reactor.rust.dubbo.http.DubboResponses;

// Generated CustomerClient'ın enjekte edildiği handler içinde:
return DubboResponses.replyAsync(
        customerClient.customerJsonNativeJsonAsync(customerId),
        DubboResponses::ok);
```

HTTP yanıtını iletirken `replyAsync` kullanın. HTTP yanıtı iptal edilirse geç gelen native body
serbest bırakılır. Handle'ı kendiniz tüketiyorsanız tüm çıkış yollarında kapatın veya bırakın.
Mevcut native JSON sözleşmesi, provider'ın null sonucunu boş body olarak taşır. JSON `null`
metni üretmez. Java business logic dönen alanlarla işlem yapacaksa normal tipli API'yi seçin.
İletme yardımcısı bu iş mantığını Rust'a taşımaz.

#### Record Veya Listeyi Java Yanıt Ağacı Oluşturmadan İletme (Henüz Yayımlanmadı)

REST endpoint, provider sonucunu yalnızca JSON olarak iletecekse bu yolu seçin:

```java
public record CustomerView(long id, String name, boolean active) {}

public interface CustomerProviderApi {
    CustomerView find(long id);
    java.util.List<CustomerView> list(int limit);
}
```

Interface'i yukarıdaki gibi `@GenerateNativeDubboClient` ile tanımlayın. Handler içinde sonucu
Java'da açıp tekrar JSON'a çevirmek yerine üretilen yardımcıyı çağırın:

```java
return DubboResponses.replyAsync(
        customerClient.listNativeJsonAsync(20),
        DubboResponses::ok);
```

Processor, dönüş tipinden kapalı bir şema üretir. Rust, Hessian yanıtını ağ I/O döngüsünde değil,
completion worker üzerinde JSON'a çevirir. Yanıt HTTP teslimine kadar native bellekte kalır.
Şemalı yolda null sonuç, JSON `null` metni olarak gönderilir.

İlk kapsam `String`, `int`, `long`, `boolean`, `double`, bunların kutulanmış tipleri, bu alanlardan
oluşan record'lar ve desteklenen listelerdir. Map, enum, genel POJO, kendine dönen record ve iç içe
liste için native yardımcı üretilmez. Normal tipli API kullanılabilir. Liste en fazla 4.096 eleman
içerir. Şema sınırları 16 KiB, 16 seviye ve record başına 64 alandır. İstemci en fazla 64 şema tutar.
Tekrarlanan Hessian referansları dahil üretilen JSON, yapılandırılmış yanıt boyutu sınırına uymalıdır.

JSON alan adları, record bileşenlerinin adlarından gelir. Bu iletme yolu Java'ya özel JSON alan
adlarını, özel serializer kurallarını veya sonlu olmayan double değerlerini desteklemez.
Endpoint bu dönüşümlere ihtiyaç duyuyorsa veya sonucu Java'da inceleyecekse normal tipli API'yi seçin.

#### Record Veya Liste Parametrelerini Native Encoder İle Gönderme (Henüz Yayımlanmadı)

Provider kapalı bir record veya liste alıyorsa aynı generated client kullanılabilir:

```java
public record CustomerQuery(String segment, int limit) {}
public interface CustomerSearchApi {
    java.util.List<CustomerView> search(CustomerQuery query);
}

// Generated client'ın enjekte edildiği handler içinde:
return DubboResponses.replyAsync(
        customerSearchClient.searchNativeJsonAsync(new CustomerQuery("active", 20)),
        DubboResponses::ok);
```

Sorguyu istemci çağrısından önce Java'da doğrulayın. Üretilen erişim kodu yalnız tanımlı alanları
sınırlı bir ikili tampona yazar. Bu yolda reflection ile alan aranmaz. Her çağrıda `Object[]`
oluşturulmaz. JNI dolu bölümü kopyalar. Record tanımlarını, listeleri, null değerleri ve UTF-16
metin içeriğini Hessian biçimine Rust çevirir. Bu, sıfır kopyalı bir istek değildir.
Yukarıdaki scalar/record/liste kapsamı geçerlidir. İç içe liste, map, enum, kendine dönen
record ve genel POJO için normal tipli API kullanılır.

Değişmeyen metot bilgileri her çağrıda değil, Rust'taki çağrı planında bir kez tutulur. Plan
istemciye aittir. İstemci kapatılınca bırakılır. İstemci başına en fazla 64 şema ve 64 istek
planı tutulur. Bir planın kodlanmış metot bilgisi en fazla 16 KiB olabilir. İstek tamponu havuzu
süreç genelinde en fazla iki adet 4 KiB dizi tutar; toplam sınır 8 KiB'dir. Daha büyük diziler
tutulmaz. Kullanılan bölüm havuza dönerken temizlenir. İstek sınırı 16 MiB ve 65.536 ziyaret
edilen değerdir. Liste en fazla 4.096 eleman içerir. Writer havuza dönmeden JNI kopyası tamamlanır.

Girdi native kapsama uymuyor, dönüş şeması uyuyorsa Java Hessian istek kodlaması ve Rust yanıt
dönüşümü birlikte kullanılabilir. Bu uyumluluk yolu en fazla iki istek codec'i ödünç tutar.
Varsayılan kalıcı tampon sınırı codec başına 4 KiB'dir. Büyük tamponlar tutulmaz. Senkron
uyumluluk encoder'ı tam boyutlu, kendisine ait diziyi döndürür. Business logic ihtiyaç
duyduğunda normal tipli yanıtta Java nesneleri oluşturulmaya devam eder.

İstek tamponu ayarları `reactor.dubbo.hessian.request-buffer-initial-bytes` (varsayılan `256`)
ve `reactor.dubbo.hessian.request-buffer-retain-max-bytes` (varsayılan `4096`) key'leridir.
Bu iki ayar Java Hessian uyumluluk encoder'ı içindir. Generated native istek writer'ının
sabit havuzunu değiştirmez. İkinci ayar, tutulan istek tamponunun kapasitesini sınırlar. RPC boyutunu veya Hessian
codec'inin bütün belleğini sınırlamaz. Daha büyük istekler RPC sınırları içinde çalışır;
işlem bitince tamponları tutulmaz. Ara sıra büyük istek gelmesi için bu değeri artırmayın.
Yalnız sürekli büyük isteklerde yeniden kullanım ihtiyacını ölçerek değiştirin.

Yeni Java paketi ve yeniden derlenmiş native dosya birlikte kullanılmalıdır. ABI 7 değişmedi;
ancak eski ABI 7 dosyalarında yeni export'lar yoktur. Bu yol açıkça seçilir. Mevcut çağrılar ve
yayımlanmış paketler bu kaynak değişiklikleriyle kendiliğinden değişmez.

BEST: Sabit Dubbo interface'leri için generated client kullanın. El yazımı descriptor ve retry kodunu
azaltır; runtime magic eklemez. ACCEPTABLE: Dinamik veya özel embedded entegrasyonlarda aşağıdaki
manuel API kullanılabilir. ANTI-PATTERN: Request başına reflective proxy oluşturmak veya metot
descriptor'ı çözmek.

Generator, üst interface'lerden miras alınan metotları da üretir. Sözleşme kontrolü derleme sırasında
yapılır. Overload edilmiş metotlar, `void` metotlar, generic service interface'leri ve çözümlenmemiş
generic metot tipleri açık bir derleme hatasıyla reddedilir. Dubbo taşıma sözleşmesini net ve generic
olmayan tiplerle kurun. Concrete record, primitive, `String`, collection veya `byte[]` kullanın.

### 5. Manuel Client Kurulumu (Desteklenen Alternatif)

Dubbo client request başına oluşturulmaz. Uygulama başlangıcında bir kez oluşturulur ve tüm request'lerde tekrar kullanılır.

```java
import com.example.catalog.CatalogProviderApi;
import com.reactor.rust.di.annotation.Bean;
import com.reactor.rust.di.annotation.Configuration;
import com.reactor.rust.di.annotation.PreDestroy;
import com.reactor.rust.dubbo.DubboReferenceSpec;
import com.reactor.rust.dubbo.NativeDubboConsumerClient;
import com.reactor.rust.dubbo.NativeDubboConsumers;
import com.reactor.rust.dubbo.NativeDubboMethodInvoker;
import com.reactor.rust.dubbo.NativeResponseHandle;

@Configuration
public final class DubboClientConfiguration {
    private final NativeDubboConsumerClient client = NativeDubboConsumers.create();

    @Bean
    public CatalogClient catalogClient() {
        DubboReferenceSpec<CatalogProviderApi> spec = DubboReferenceSpec
                .builder(CatalogProviderApi.class)
                .timeoutMs(1000)
                .retries(0)
                .check(false)
                .lazy(true)
                .build();

        NativeDubboMethodInvoker<byte[]> invoker =
                client.method(spec, "nestedCatalogJson", byte[].class);

        return new CatalogClient(invoker);
    }

    @PreDestroy
    public void shutdown() {
        client.close();
    }
}
```

Dikkat edilmesi gerekenler:

- `NativeDubboConsumerClient` tek instance olarak yaşamalıdır.
- `NativeDubboMethodInvoker` startup'ta hazırlanır; request sırasında tekrar hesaplanmaz.
- `shutdown()` içinde `client.close()` çağrılmalıdır. Bu native client ve connection kaynaklarını temizler.

### 6. Java Client Wrapper Yazın

Handler veya business service içinde doğrudan Dubbo detaylarıyla çalışmamak daha temizdir. Küçük bir wrapper class yazın.

```java
import com.reactor.rust.dubbo.NativeDubboMethodInvoker;
import com.reactor.rust.dubbo.NativeResponseHandle;

import java.util.concurrent.CompletableFuture;

public final class CatalogClient {
    private final NativeDubboMethodInvoker<byte[]> nestedCatalogJson;

    public CatalogClient(NativeDubboMethodInvoker<byte[]> nestedCatalogJson) {
        this.nestedCatalogJson = nestedCatalogJson;
    }

    public byte[] nestedCatalogJson() {
        return nestedCatalogJson.invoke();
    }

    public CompletableFuture<byte[]> nestedCatalogJsonAsync() {
        return nestedCatalogJson.invokeAsync();
    }

    public CompletableFuture<NativeResponseHandle> nestedCatalogNativeJsonAsync() {
        return nestedCatalogJson.invokeNativeJsonResponseAsync();
    }
}
```

`invoke()` senkron çağrıdır.

`invokeAsync()` async çağrıdır. Handler `CompletionStage` dönebiliyorsa bu yol daha doğrudur; request worker thread'i Dubbo cevabını bloklayarak beklemez.

### 7. Handler İçinden Kullanın

#### REST Yanıt Sahipliği (0.9.2)

Aşağıdaki adaptör Dubbo `0.9.2` paketindedir. İsteğe bağlı REST
entegrasyonu ve eşleşen REST/platform `4.8.2` native paketi gerekir. Native JSON body örneği:

```java
import com.reactor.rust.annotations.RustRoute;
import com.reactor.rust.di.annotation.Autowired;
import com.reactor.rust.dubbo.http.DubboResponses;
import com.reactor.rust.http.RawResponse;
import com.reactor.rust.http.ResponseEntity;

import java.util.concurrent.CompletableFuture;

public final class CatalogHandler {
    @Autowired
    private CatalogClient catalogClient;

    @RustRoute(
            method = "GET",
            path = "/api/v1/catalog",
            responseType = RawResponse.class
    )
    public CompletableFuture<ResponseEntity<RawResponse>> catalog() {
        return DubboResponses.replyAsync(
                catalogClient.nestedCatalogNativeJsonAsync(), DubboResponses::reply);
    }
}
```

`DubboResponses.ok(handle)` sahipliği HTTP `200` ile devreder; `created(handle)` ise `201` kullanır.
`reply(handle)` handle'ın durumunu korur. `reply(ResponseEntity<NativeResponseHandle>)`, uygulamanın
açık durum ve başlıklarını korur. Native body byte'ları Rust'ta kalır. Geçici handle'ın sahipliğini
yalnız bir kez devredin; ID'sini çıkarıp yeniden kullanmayın. Bu yardımcıları kalıcı yanıt için kullanmayın.

REST/platform 4.8.2 APT ile eşdeğer handler doğrudan taşıyıcıyı dönebilir:

```java
@GetMapping("/api/v1/catalog")
public CompletionStage<NativeResponseHandle> catalog() {
    return catalogClient.nestedCatalogNativeJsonAsync();
}
```

`com.reactor.rust.dubbo.NativeResponseHandle` ve `java.util.concurrent.CompletionStage` kullanın.
Native JSON handle tipi budur; ayrı bir `NativeJsonHandle` API'si yoktur. APT, sync ve
`ResponseEntity<NativeResponseHandle>` dönüşlerini de istek yolunda reflection olmadan uyarlar.
Üretilmiş startup kaydını paketleyin. Core'a zorunlu Dubbo bağımlılığı eklenmez.

`replyAsync(source, DubboResponses::reply)`, HTTP iptalinde kaynak RPC'yi iptal etmez. Sınırlı RPC
deadline'ı sürer; geç gelen owned yanıt iletilemezse kapatılır. Normal yazım sahipliği tüketir;
iptal/hata temizliği owner'ı bırakır. Bu adaptörü iptal edilebilir `thenApply` zinciriyle değiştirmeyin.
Buffer yeniden yazımı mevcut sonucu yazar; provider işini tekrarlamaz ve yanıt byte'larını otomatik
cache'lemez.

K-001 gereği birincil köprü JNI'dır. Dubbo ABI `7` ve REST ABI `29` imzaları değişmez; ek temizleme
export'ları yine koordineli yeni native derleme ve eşleşen provenance gerektirir. Yalnız Java'yı
güncellemek yayımlanmış native dosyaları güncellemez. ARM çalışma onayı iddiası yoktur.

Provider hata verirse veya timeout olursa uygulama katmanında kontrollü HTTP response dönün. Örneğin 503 ve kısa bir JSON hata body çoğu senaryo için yeterlidir.

### 8. Route Seviyesinde Limit Ekleyin

Native client kendi içinde `max-inflight` ve queue limitleriyle korunur. Fakat HTTP endpoint seviyesinde de limit olması daha doğrudur.

Düşük RSS servislerde route bulkhead küçük tutulur. Overload durumunda kontrollü 503 dönmek, binlerce request'i queue'da bekletmekten daha sağlıklıdır.

### 9. Production Öncesi Test Edin

Canlıya çıkmadan önce şu senaryoları test edin:

- Dubbo kapalı idle RSS.
- Dubbo açık idle RSS.
- Load sonrası RSS ve 30 saniye idle sonrası RSS.
- c64, c256, c512, c1000 concurrency.
- Provider restart olduğunda consumer tekrar çağrı yapabiliyor mu?
- Provider yavaşladığında timeout çalışıyor mu?
- Queue dolduğunda sistem memory şişirmeden kontrollü hata dönüyor mu?
- Uygulama kapanırken native client release ediliyor mu?

## Property Referansı

Tüm ayarlar `reactor.dubbo.` prefix'i ile başlar.

Değerler üç yerden gelebilir:

- Java `Properties` objesi.
- Java system property.
- Environment variable.

System property ve environment variable, `Properties` objesindeki değerin üstüne yazar.

Environment variable yazarken büyük harf kullanın, `.` ve `-` karakterlerini `_` yapın:

```text
REACTOR_DUBBO_TIMEOUT_MS=1000
REACTOR_DUBBO_NATIVE_ASYNC_WORKERS=8
```

### Temel Ayarlar

| Property | Varsayılan | Ne İşe Yarar? | Ne Zaman Değiştirilir? |
| --- | ---: | --- | --- |
| `reactor.dubbo.application-name` | `rust-java-rest-dubbo-consumer` | Consumer adıdır. Log, diagnostic ve official mode metadata için anlamlıdır. | Servis adınızla değiştirin. Örnek: `orders-api`. |
| `reactor.dubbo.transport` | `native` | Dubbo çağrısını hangi transport'un yapacağını belirler. `native` Rust data-plane kullanır, `official` resmi Dubbo stack'i kullanır. | Düşük RSS için `native` kalsın. Full Dubbo özellikleri gerekiyorsa `official` kullanın. |
| `reactor.dubbo.providers` | boş | Static provider listesidir. Format: `host:port,host2:port`. Doluysa `NativeDubboConsumerClient` Java ZooKeeper discovery başlatmaz. | Kubernetes Service DNS, config veya sidecar provider list kullanıyorsanız doldurun. |
| `reactor.dubbo.registry-address` | `zookeeper://127.0.0.1:2181` | `providers` boş ise ZooKeeper adresidir. | Dynamic provider discovery gerekiyorsa ayarlayın. |
| `reactor.dubbo.registry-root` | `dubbo` | ZooKeeper içinde provider node'larının root path'idir. | Provider'lar farklı root altında register oluyorsa değiştirin. |
| `reactor.dubbo.registry-check` | `false` | Registry yoksa startup davranışını etkiler. | Rolling deploy için genelde `false` kalır. Dependency kritikse readiness check ekleyin. |

### Çağrı Davranışı

| Property | Varsayılan | Ne İşe Yarar? | Ne Zaman Değiştirilir? |
| --- | ---: | --- | --- |
| `reactor.dubbo.timeout-ms` | `1000` | Tek bir Dubbo çağrısının ne kadar bekleyeceğini belirler. | Provider normalde daha yavaşsa artırın. p99 önemliyse düşük tutun. |
| `reactor.dubbo.retries` | `0` | Başarısız çağrı sonrası kaç ek deneme yapılacağını belirler. | Sadece idempotent metotlarda artırın. Aksi halde duplicate iş ve p99 artışı yaratabilir. |
| `reactor.dubbo.check` | `false` | Reference startup'ta provider varlığını zorunlu görsün mü? | Rolling restartlarda `false` daha yumuşaktır. Dependency zorunluysa readiness ile kontrol edin. |
| `reactor.dubbo.lazy` | `false` | Reference'ın geç oluşturulması davranışıdır. | Startup'ta Dubbo hazırlığı istemiyorsanız kullanılabilir. |
| `reactor.dubbo.protocol` | `dubbo` | Classic Dubbo protocol adıdır. | Genelde değiştirilmez. |
| `reactor.dubbo.serialization` | `hessian2` | Dubbo serialization adıdır. | Native mode için `hessian2` kalsın. |
| `reactor.dubbo.cluster` | `failfast` | Desteklenen değerler: `failfast`, `failover`. | Latency için `failfast`. İdempotent çağrı ve provider alternatifi varsa `failover`. |
| `reactor.dubbo.loadbalance` | `random` | Desteklenen değerler: `random`, `roundrobin`. | Varsayılan `random` yeterlidir. Basit eşit dağılım için `roundrobin`. |

### Native Kaynak Limitleri

| Property | Varsayılan | Ne İşe Yarar? | Ne Zaman Değiştirilir? |
| --- | ---: | --- | --- |
| `reactor.dubbo.max-inflight` | `32` | Aynı anda devam eden native Dubbo çağrı limitidir. | Düşük RSS için azaltın. Provider kapasitesi yüksekse ve testlerle doğrulandıysa artırın. |
| `reactor.dubbo.max-response-bytes` | `8388608` | Native Dubbo response frame için maksimum boyuttur. | Provider daha büyük response döndürüyorsa artırın. Gereksiz büyütmek RSS riskidir. |
| `reactor.dubbo.native-connections-per-endpoint` | `1` | Her provider endpoint için Rust keepalive TCP connection limitidir. | Ölçülmüş iki kanallı DB write yolu için `2` kullanın. Daha yüksek değerleri yalnız provider kapasite testi sonrası seçin. |
| `reactor.dubbo.native-max-idle-connections-per-endpoint` | `1` | Endpoint başına tekrar kullanılmak üzere tutulacak tamamlanmış connection sayısını sınırlar. | `native-connections-per-endpoint` değerinden büyük vermeyin. Idle RSS önemliyse düşük tutun. |
| `reactor.dubbo.native-idle-connection-ttl-ms` | `30000` | Bu süreden uzun idle kalan pooled connection'ı yeniden kullanmadan önce kapatır. Yeni çağrı yeni connection ile başlar. | Provider idle connection'ı daha erken kapatıyorsa provider timeout değerinden daha küçük bir değer seçin. Geçerli aralık: `1000..3600000`. |
| `reactor.dubbo.native-async-workers` | `1` | Async Dubbo çağrı işleyici worker sayısıdır. | Low-RSS için küçük tutun. Connection sayısıyla birlikte yalnız benchmark sonrası artırın. |
| `reactor.dubbo.native-async-queue-capacity` | `32` | Async çağrı queue limitidir. Doluysa çağrı fail-fast olur. | Her zaman bounded kalsın. Worker ve route bulkhead ile birlikte ayarlayın. |
| `reactor.dubbo.native-async-transport` | `blocking` | Async çalışma modelidir. `blocking` en küçük worker modelini kullanır; `tokio-demux` provider connection üzerinde Rust async request-id demux kullanır. | En düşük RSS ve düşük trafik için `blocking`. Read-heavy/yüksek concurrency için Docker RSS + p99 gate geçerse `tokio-demux`. |
| `reactor.dubbo.native-thread-stack-bytes` | `262144` | Native Dubbo worker ve Tokio thread stack boyutudur. Geçerli aralık: `131072..8388608`. | Memory-first profilde `262144` kalsın. Yalnız stack overflow kanıtı varsa artırın. Düşürürseniz tüm route smoke testlerini çalıştırın. |

Transport seçimi native client bazında karşılıklı dışlayıcıdır. `blocking` yalnız blocking endpoint
pool'larını açar. Async endpoint pool açmaz. `tokio-demux` yalnız async endpoint pool'larını açar;
senkron Java facade da aynı Tokio runtime üzerinden çalışır. Bu durumu
`nativeDubboBlockingEndpointPools` ve `nativeDubboAsyncEndpointPools` metrikleriyle doğrulayın.
Overload'u saklamak için iki kaynak modelini birlikte açmayın.

Blocking transport, en az 100 ms idle kalan connection'ı yeniden kullanmadan önce kontrol eder.
Provider tarafından kapatılmış socket request başlamadan havuzdan çıkarılır. Request byte'larının
gönderilmiş olabileceği bir write çağrısı kör şekilde retry edilmez. Provider restart testlerinde
`nativeDubboIdleConnectionsExpired`, `nativeDubboIdleConnectionValidations`,
`nativeDubboStaleIdleConnectionsDiscarded` ve `nativeDubboStaleConnectionRetries` metriklerini izleyin.

### ZooKeeper ve Official Mode Ayarları

| Property | Varsayılan | Ne İşe Yarar? | Ne Zaman Değiştirilir? |
| --- | ---: | --- | --- |
| `reactor.dubbo.registry-timeout-ms` | `3000` | ZooKeeper connect/operation timeout. | Sadece ZooKeeper discovery modunda anlamlıdır. |
| `reactor.dubbo.registry-session-timeout-ms` | `30000` | ZooKeeper session timeout. | Registry ortamınız farklı değer istiyorsa değiştirin. |
| `reactor.dubbo.connections` | `1` | Official mode connection ayarıdır. Native modda `native-connections-per-endpoint` kullanılır. | Official mode kullanıyorsanız ayarlayın. |
| `reactor.dubbo.share-connections` | `1` | Official mode shared connection ayarıdır. | Official mode için anlamlıdır. |
| `reactor.dubbo.refer-thread-num` | `1` | ZooKeeper provider refresh worker sayısıdır. Request worker değildir. | Çok sayıda reference aynı anda refresh oluyorsa artırılabilir. |
| `reactor.dubbo.runtime-profile` | `micro-dubbo` | Host uygulamanın okuyabileceği profil bilgisidir. | Ölçülmüş ihtiyacınıza göre `micro-dubbo` veya `balanced-dubbo` kullanın. |

## Başlangıç Profilleri

Low-RSS:

```properties
reactor.dubbo.transport=native
reactor.dubbo.providers=provider-1:20880
reactor.dubbo.retries=0
reactor.dubbo.timeout-ms=800
reactor.dubbo.max-inflight=64
reactor.dubbo.native-connections-per-endpoint=2
reactor.dubbo.native-idle-connection-ttl-ms=30000
reactor.dubbo.native-async-workers=2
reactor.dubbo.native-async-queue-capacity=64
```

Balanced:

```properties
reactor.dubbo.transport=native
reactor.dubbo.providers=provider-1:20880,provider-2:20880
reactor.dubbo.retries=0
reactor.dubbo.timeout-ms=1200
reactor.dubbo.max-inflight=512
reactor.dubbo.native-connections-per-endpoint=16
reactor.dubbo.native-async-workers=8
reactor.dubbo.native-async-queue-capacity=1024
```

Low-RSS profilde memory daha kontrollüdür; overload durumunda 503 kabul edilir.

Balanced profilde Dubbo throughput daha iyi olur. Fakat provider kapasitesi ve route bulkhead de buna göre ayarlanmalıdır.

## Native Mode ve Official Mode Farkı

Native mode varsayılandır. Amacı consumer JVM içinde gereksiz class, thread ve native buffer maliyetini azaltmaktır. Bu modda resmi Dubbo `ReferenceConfig`, registry directory, official remoting, Netty, Java ZooKeeper client ve Hessian Lite hot no-arg `byte[]` path için zorunlu değildir.

Official compatibility path gerekiyorsa `DubboConsumers`/`DubboConsumerClient` kullanın. Bu yol daha fazla Dubbo uyumluluğu sağlar, fakat düşük-RSS native static path kadar küçük değildir.

Official mode, tam Dubbo davranışı gereken yerlerde kullanılır. Daha fazla özellik sağlar, fakat RSS ve classpath maliyeti daha yüksektir.

## Şu An Bilerek Kapsam Dışı Bırakılanlar

Native mode şu özellikleri hedeflemez:

- Dubbo config-center ve metadata-center.
- `/consumers` altında consumer registration.
- Resmi Dubbo router/governance kuralları.
- Triple, REST protocol, HTTP/2, callback, generic invocation.
- Full official filter-chain uyumluluğu.
- Tek connection üzerinde multiplexed request demux.

Bu özellikler gerekiyorsa official mode veya ayrı bir Dubbo integration service daha doğru olur.

## Production Kontrol Listesi

- Generated client kullanın. Manuel invoker kurulumunu yalnız desteklenmeyen özel kontratlar için tutun.
- Registry davranışı gerçek ihtiyaç değilse Kubernetes Service DNS ile static discovery kullanın.
- İşlem açıkça idempotent değilse command çağrılarında retry değerini `0` tutun.
- Timeout, max-in-flight, queue kapasitesi, connection ve route admission değerlerini birlikte sınırlayın.
- Java body'yi incelemeyecek veya değiştirmeyecekse native response handle kullanın.
- Dependency readiness kontrolünü process liveness kontrolünden ayırın.
- Provider restart, endpoint kaybı, c64/c256 yük, p99, `503`, RSS ve yük sonrası idle testi yapın.
- Eksik bir governance özelliği correctness için zorunluysa official mode kullanın. Business kodunda
  eksik bir taklidini geliştirmeyin.

## Kısa Sözlük

| Terim | Basit anlamı |
| --- | --- |
| Discovery | Consumer'ın provider adreslerini nasıl aldığı |
| Static discovery | Ayarlanmış adres veya Service DNS; arkasında birden fazla replica olabilir |
| Native mode | Bilinçli olarak küçük tutulan Dubbo özellik setini kullanan Rust transport |
| Official mode | Daha geniş uyumluluk ve daha büyük JVM yüzeyi sunan Apache Dubbo client runtime |
| Demux | Async response'un request kimliğiyle eşleştirilmesi |
| Bulkhead | Bir bağımlılığın bütün kapasiteyi tüketmesini engelleyen eşzamanlılık sınırı |
| Native response handle | Provider body Java `byte[]` olmadan Rust belleğinden gönderilirken taşınan response kimliği |

## Derleme
