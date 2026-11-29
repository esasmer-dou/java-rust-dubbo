# java-rust-dubbo

[English](README.md) | [Türkçe](README.tr.md)

## Start With 0.9.2

Bounded Tokio I/O and Java completion pools are isolated. Metadata encoding is reused within a fixed budget; request arguments and responses are not cached. The separate native-provider modules remain experimental and are not the default provider.

[Usage guide](docs/functional-operations.md) · [Release notes](docs/RELEASE_NOTES_v0.9.2.md)

New usage guide: [Explicit, bounded operations](docs/functional-operations.md).

### Completion Queue Ownership (0.9.2)

The coordinated native runtime releases a reserved `tokio-demux` completion queue slot
when a worker dequeues the result, before it calls Java. The response-body permit
stays held until that callback returns. A continuation can submit its next RPC
without being rejected by its own already-dequeued queue slot; body memory stays
bounded. No queue size, timeout, transport default or ABI changes.

Native rejection messages now identify the full queue: completion, async-worker
or endpoint request queue. The client inflight limit has its own message. A full
queue still rejects work; these messages do not imply a provider outage. Public
HTTP errors remain sanitized by the application. `blocking` transport does not
use the Tokio completion queue and does not gain this scheduling change.

Keep completion continuations short and non-blocking. Starting the next RPC and
returning its stage is supported. Calling `join()` or `get()` inside that
continuation can occupy every completion worker while waiting for another result
that needs the same workers. Move blocking business work to a separately bounded
application executor; do not use the common pool or increase queues to hide it.

Use Dubbo `0.9.2` with REST/platform `4.8.2`. The coordinated native package contains
this fix. Do not copy a replacement SO/DLL into an older artifact.

### Isolated Async Completions (0.9.0)

The `tokio-demux` transport caps I/O workers at the available CPU budget
and the configured worker limit. A separate bounded native completion pool keeps
the configured count. With two configured workers and one available CPU, this
means one I/O thread **plus two completion threads**. A multi-CPU process can
use both I/O workers.
Only completion threads attach to the JVM. No Java executor or Hyper worker is
used. Blocking transport is unchanged. When `tokio-demux` is not selected, these
async pools are not created. Selecting it eagerly starts the bounded completion
pool, even before the first business call.

For a configured Tokio client, completion workers attach to the JVM before the
client is returned. Thread startup and the two immutable JSON metadata strings
are not deferred to its first RPC. This does not invoke a provider business method.

Unreleased source change: Rust still enforces each RPC deadline. The Java lost-callback safety guard uses
one shared check while clients are open, instead of one timer and cleanup callback
per RPC. It reuses the JDK's delayed-completion facility; there is no new Java
executor. The guard keeps its existing extra one-second grace period, with up to
50 ms check granularity. Normal RPC timeouts are not increased. Checking stops
after the last client closes and pending calls are cleared. Close consumers when
their owning application stops. An open, idle consumer retains the lightweight
shared check (about 20 ticks per second); it does not create one timer per RPC.
This source change has not passed every RPS/p99/peak-RSS comparison and is not a
feature of the published package yet.

Queue capacity is reserved before sending an RPC and released when a completion
worker dequeues the result. A separate body budget includes both queued and executing
completions. A slow continuation cannot turn the completion queue into an
unbounded collection of response bodies. Sent business calls are not replayed.
The extra native threads use the configured native stack size. This is not a
zero-cost feature or a universal RSS/p99 guarantee. Use matching packaged
Java/native artifacts; Dubbo ABI 7 and service annotations are unchanged.

Unreleased experimental provider work is isolated in the
[explicit shared-engine adapter](native-provider/README.md)
([Turkish](native-provider/README.tr.md)). It is opt-in, not the default provider,
and reuses the shared JNI native engine; it does not implement an acceptor in
`rust-spring`. Current source bounds connection, response, wire-byte and parser
work. Linux functional tests cover the generated codecs and real blocking and
Tokio-demux consumer calls. These checks do not qualify every platform or prove
an RSS/RPS improvement.
The parser-policy and collection-allocation fixes are not in the published
packages. They require a coordinated Java/native release; do not replace only
the native file. The factory checks capability gauges and rejects older binaries
that do not provide the required admission and parser limits.

[![Version](https://img.shields.io/badge/version-0.9.2-blue.svg)](https://github.com/esasmer-dou/java-rust-dubbo/releases/tag/v0.9.2)
[![REST line](https://img.shields.io/badge/rust--java--rest-4.8.2-green.svg)](https://github.com/esasmer-dou/rust-java-rest/releases/tag/v4.8.2)

`java-rust-dubbo` is a small Dubbo consumer library for the Java/Rust REST framework.

Use it when your REST application is written in Java, your HTTP server is handled by the Rust native layer, and you only need to call Dubbo providers from your Java services without bringing a full Spring Boot or full Apache Dubbo runtime into the REST process.

The library keeps the programming model simple:

- Your handlers, services, and components stay in Java.
- The HTTP I/O plane stays in Rust Hyper through the Java/Rust REST framework.
- Dubbo calls can use a Rust native transport for lower JVM RSS.
- ZooKeeper and the official Dubbo/Netty client stack are optional, not default requirements.

The current aligned release is `java-rust-dubbo:0.9.2` with `rust-java-rest:4.8.2`. It keeps one
declarative client set, one shared bounded transport lifecycle, repeatable generated client
declarations, and build-time validation. Existing provider restart handling and the exclusive
`blocking` or `tokio-demux` transport planes remain in place.

## Start Here

| I need... | Start with... |
| --- | --- |
| Lowest-RSS consumer behind Kubernetes Service DNS | Generated client, native static discovery, and `tokio-demux` |
| ZooKeeper provider discovery without official Dubbo data plane | Generated client, ZooKeeper discovery, and native transport |
| Full Dubbo governance and compatibility | Official mode, accepting its larger JVM surface |

For an executable consumer/provider pair, use
[`rest-sample-dubbo-consumer`](https://github.com/esasmer-dou/rest-sample-dubbo-consumer) and
[`rest-sample-dubbo-provider`](https://github.com/esasmer-dou/rest-sample-dubbo-provider).

## Contents

- [Five-minute decision](#five-minute-decision)
- [Maven dependency](#maven)
- [Public API boundary](#public-api-boundary)
- [Generated client quick start](#quick-start)
- [Configuration reference](#configuration-reference)
- [Starting profiles](#suggested-starting-profiles)
- [Native and official modes](#native-mode-vs-official-mode)
- [Native-mode limits](#current-native-mode-limits)
- [Build and artifacts](#build)

## Five-Minute Decision

| Your environment | Use | JVM surface |
| --- | --- | --- |
| Kubernetes Service DNS or known provider address | Native static discovery | No official Dubbo, Netty, or ZooKeeper client runtime |
| Provider list must be watched in ZooKeeper | Native transport plus ZooKeeper discovery | ZooKeeper client is loaded; official Dubbo data plane is still avoided |
| Full Dubbo governance is mandatory | Official mode | Full Dubbo/Netty runtime and its larger thread/class surface |

For the smallest production consumer, start with `rust-java-starter-dubbo`, generated clients, static
Service DNS, `tokio-demux`, and a bounded per-route admission limit. Keep business decisions and
typed interfaces in Java. The generated client removes dynamic proxy and repeated method-plan work.

Do not enable ZooKeeper only because the provider has multiple replicas. A Kubernetes Service can
load-balance one stable DNS name across those replicas. Use ZooKeeper when its registry semantics,
provider metadata, or cross-platform discovery are real requirements.

## Request Flow

```mermaid
flowchart LR
    HTTP["HTTP client"] --> RH["Rust Hyper"]
    RH --> J["Java handler and service"]
    J --> C["Generated Dubbo client"]
    C --> NT["Bounded Rust Dubbo transport"]
    NT --> P["Dubbo provider"]
```

Java owns the service contract, validation, business decision, and response choice. Rust owns the
bounded client transport, connection reuse, timeout, and optional native response handle. Static
discovery does not mean one provider pod; the address can be a Kubernetes Service that fronts many
replicas.

## When To Use It

Recommended for:

- REST services that need to call classic Dubbo providers.
- Low-RSS Java services where loading the full Dubbo client stack is too expensive.
- Kubernetes deployments where provider addresses can come from service DNS, config, or a sidecar-generated provider list.
- Read-heavy or JSON-returning Dubbo methods where the provider can return a `byte[]` JSON body.
- Java/Rust REST framework applications that want explicit setup instead of auto-configuration magic.

Use the official Dubbo stack instead when you need full Dubbo governance, config-center, metadata-center, official routers, callbacks, generic invocation, Triple, REST protocol, or full filter-chain compatibility.

## Maven

```xml
<dependency>
  <groupId>com.reactor</groupId>
  <artifactId>java-rust-dubbo</artifactId>
  <version>0.9.2</version>
</dependency>
```

This artifact is published to GitHub Packages, not Maven Central. If the repository or package is private, the consuming project must also declare the GitHub Packages Maven repository and authenticate with a GitHub personal access token.

Add this repository to the consuming project's `pom.xml`:

```xml
<repositories>
  <repository>
    <id>github</id>
    <name>GitHub Packages</name>
    <url>https://maven.pkg.github.com/esasmer-dou/java-rust-dubbo</url>
  </repository>
</repositories>
```

Then add credentials to the consumer machine's `~/.m2/settings.xml`. The `<id>` must match the repository id above:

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

The token must be a classic GitHub PAT with `read:packages`. For private repositories, also grant repository access to the private repo, commonly through the `repo` scope. If your organization uses SSO, authorize the token for the organization. Do not put the token directly in `pom.xml`.

If a collaborator can read the repository but still receives `401` or `404` from Maven, check the package settings on GitHub. The package should either inherit access from `esasmer-dou/java-rust-dubbo`, or the collaborator/team should be granted at least `Read` access to the package.

In native mode this dependency is intentionally small. It does not pull ZooKeeper, Netty, Hessian Lite, or the official Dubbo client stack into your application unless you choose to add and use the official mode.

For the smallest static-provider native setup, use the `native-static` classifier instead of the full JAR:

```xml
<dependency>
  <groupId>com.reactor</groupId>
  <artifactId>java-rust-dubbo</artifactId>
  <version>0.9.2</version>
  <classifier>native-static</classifier>
</dependency>
```

Use this classifier only when all of these are true:

- You use `reactor.dubbo.transport=native`.
- You set `reactor.dubbo.providers=host:port,...`.
- Your hot Dubbo method is the low-overhead no-argument `byte[]` path.
- You do not need Java ZooKeeper discovery, official Dubbo mode, or Java Hessian argument encode/decode in the consumer.

If you need ZooKeeper discovery, argument-bearing Dubbo methods, DTO decoding, official Dubbo compatibility, or full governance behavior, use the normal dependency without the classifier. The normal artifact keeps those compatibility paths available.

The Java/Rust framework native library must also be present. In `rust-java-rest`, the framework loads that native library for you. In standalone tests, make sure `rust_hyper` is available through `java.library.path`.

Native Dubbo transport requires Dubbo native ABI `7`. The current aligned source runtime
uses REST ABI `29`, Redis ABI `6`, and Glowroot ABI `6`. The published Maven version shown in this
guide is `rust-java-rest:4.8.2`; use the native artifact packaged with the same coordinated ABI line.
Framework startup verifies the packaged source revision and platform hash. `NativeDubboBridge` also
checks the Dubbo ABI before the first native client is created. Do not copy a DLL/SO from an older
framework release into a newer image.

## Public API Boundary

Use the public classes under `com.reactor.rust.dubbo`, `com.reactor.rust.dubbo.config`,
`com.reactor.rust.dubbo.support`, and `com.reactor.rust.dubbo.provider` in application code.

Common consumer classes:

- `DubboConsumerConfig`
- `DubboReferenceSpec`
- `NativeDubboConsumerClient`
- `NativeDubboConsumers`
- `NativeDubboMethodInvoker`
- `DubboConsumerSupport`
- `com.reactor.rust.dubbo.codegen.GenerateNativeDubboClient` from the build-only `codegen` classifier

Common provider classes:

- `DubboApplicationProperties`
- `DubboProviderApplication`
- `DubboProviderRuntimeTuning`
- `DubboProviderSupport`
- `DubboServiceBinding`
- `PlainDubboProvider`
- `ZookeeperDubboProviderRegistration`
- `com.reactor.rust.dubbo.provider.jdbc.JdbcRepository`
- `com.reactor.rust.dubbo.provider.jdbc.HikariDataSources`

Classes under `com.reactor.rust.dubbo.internal.*` are implementation details. They are separated by responsibility so the runtime is easier to maintain:

- `internal.nativeclient`: native Dubbo transport reference, codec, descriptor, and native provider watcher.
- `internal.direct`: optional official Dubbo direct invoker path.
- `internal.registry`: ZooKeeper provider discovery and Dubbo URL helpers.
- `internal.runtime`: Dubbo runtime model and low-RSS Netty tuning.
- `internal.util`: small runtime utilities.

Do not import `internal.*` from your service. Those packages can change between minor or patch releases without source compatibility guarantees. Source compatibility is guaranteed only for the public API listed above.

## Declarative Consumer And Provider Helpers

`DubboConsumerSupport` and `DubboProviderApplication` remove repeated configuration and lifecycle
code. They do not discover business services automatically. Configuration selects the active
runtime surface, while your code still lists every provider interface and consumer adapter
explicitly.

Recommended consumer example:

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

The annotation processor generates `CatalogClient.create(client, support)` and one exact async
method per Dubbo interface method. Supported `byte[]` signatures also get a `...NativeJsonAsync()`
method that can keep the response body in Rust native memory. See the signature table below.
Method descriptors, return types, group, version,
retry policy, and optional metrics access are fixed at build time. The generated wrapper does not use
the dynamic proxy path. `NativeDubboConsumerClient` resolves each Java interface `Method` once while
the client is created; request handling does not use proxy dispatch, method-name lookup, or reflection.

Provider example:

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

The named module contains only the explicit resource and service plan:

```java
public void configure(DubboProviderApplication.ModuleContext context) {
    CatalogRepository repository = context.manage(
            CatalogRepository.fromProperties(context.properties()));
    context.services(
            service(CatalogService.class, new CatalogServiceImpl(repository)),
            service(CustomerQueryService.class, new CustomerQueryServiceImpl(repository)));
}
```

The application declares the service and resource. The library owns export, registry registration,
low-RSS provider defaults, startup rollback, shutdown hooks, and reverse-order resource cleanup.
The builder remains available for unusual embedded lifecycle requirements.

Declarative providers also get a bounded Dubbo/Netty executor. These properties are mapped to the
exported Dubbo URL before the server starts:

```properties
dubbo.provider.executor.thread-pool=eager
dubbo.provider.executor.core-threads=1
dubbo.provider.executor.max-threads=8
dubbo.provider.executor.queue-capacity=16
dubbo.provider.executor.idle-timeout-ms=30000
dubbo.provider.executor.io-threads=1
```

This avoids Dubbo's default `200` handler-thread ceiling in small pods. `cached` is rejected because
it is not a bounded production choice. Direct callers of the six-argument `ProviderConfig`
constructor retain Dubbo defaults; `DubboProviderSupport` and `DubboProviderApplication` apply the
bounded configuration above. Increase it only if the provider and its database can handle more concurrent calls.

BEST: keep the service list explicit and move only duplicated lifecycle code to these helpers.
ANTI-PATTERN: adding an automatic provider scanner that exports every interface on the classpath.

`DubboServiceBinding.service(...)` is startup metadata only. It validates that the implementation
matches the interface and registers the explicit list before Dubbo starts. It does not add a wrapper,
lookup, allocation, or dispatch layer to a provider invocation.

Provider-side DB helpers are optional. Use them when a plain Dubbo provider needs the same
low-boilerplate JDBC/Hikari lifecycle pattern as the sample provider. They do not generate SQL and
they do not map rows automatically. Your provider still owns SQL, indexes, row mapping, transaction
boundaries, and write idempotency. Hikari pool tuning keys have small built-in defaults, so a
provider can start with only JDBC URL, driver, username and password.

## Quick Start

This section shows the complete flow for adding a Dubbo consumer to a Java/Rust REST application.

### 1. Add The Dependency

Add the Maven dependency shown above to your application.

If your application pulls from the private GitHub package, also add the GitHub Packages repository and `~/.m2/settings.xml` credentials from the Maven section. Adding only the dependency is not enough because Maven Central does not host this artifact.

If your project is already using the Java/Rust REST framework, the native library is usually loaded by the framework. You do not need a Dubbo Spring Boot starter.

### 2. Add Basic Properties

For the lowest-RSS setup, start with native transport and static providers:

```properties
reactor.runtime.profile=micro-dubbo
reactor.dubbo.enabled=true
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

What this means:

- `transport=native` tells the library to use the Rust Dubbo data-plane.
- `runtime-profile=micro-dubbo` keeps native workers, queues, refresh queues, and Netty fallback settings narrow.
- `providers=host:port` tells `NativeDubboConsumerClient` where the provider is. With this set, the native low-RSS path does not start Java ZooKeeper.
- `retries=0` keeps latency predictable and avoids duplicate provider calls.
- `max-inflight` and native queue settings prevent unlimited memory growth under load.

If you leave `reactor.dubbo.providers` empty, `NativeDubboConsumerClient` uses ZooKeeper discovery. That is supported, but it adds Java ZooKeeper classes and at least a small discovery thread footprint. Use it when provider failover must come from ZooKeeper; otherwise prefer static providers, Kubernetes service DNS, or a sidecar-generated provider list.

For very small pods, also tune the host JVM. The library can keep Dubbo small, but OpenJ9 still needs
an explicit small CPU view to avoid extra JVM worker/JIT footprint:

```bash
-Xms8m -Xmx48m -Xss256k -Xquickstart -Xtune:virtualized -Xshareclasses:none -XX:ActiveProcessorCount=1
```

For very low traffic services only, adding `-Xnojit` can reduce RSS further. It is not a general
throughput default; measure RPC p99 and CPU before using it in production.

### 3. Define The Dubbo Service Interface

Use the same interface name and method signature that the provider exports.

For the fastest current native path, a no-argument method returning `byte[]` is preferred when the provider can return ready-to-send JSON:

```java
package com.example.catalog;

public interface CatalogProviderApi {
    byte[] nestedCatalogJson();
}
```

The returned `byte[]` can be JSON, MessagePack, protobuf bytes, or any binary payload your HTTP layer knows how to represent.

For command/read-with-parameter routes where the request body is already JSON, the native path also supports these low-overhead signatures:

```java
public interface CustomerCommandApi {
    byte[] createCustomer(byte[] commandJson);

    byte[] patchCustomer(long customerId, byte[] commandJson);
}
```

When called through `invokeNativeJsonResponseAsync(byte[])` or
`invokeNativeJsonResponseAsync(long, byte[])`, these signatures keep request encoding
in the Rust Hessian subset. The response body stays native. Ordinary
`invokeAsync(...)` calls still use the existing Java codec for these arguments.
Use typed record/list methods when the consumer needs to inspect domain fields.

**Unreleased correction: nullable binary arguments.** The native argument path now
preserves the difference between `null` and `new byte[0]`. The provider receives a
Hessian null for the former and an empty binary value for the latter. This applies
to both signatures above, including reused request templates. Java validation and
the provider's handling of missing input remain your responsibility.

For REST JSON pass-through, prefer the native HTTP response handle path when possible:

```java
public CompletableFuture<ResponseEntity<RawResponse>> catalog() {
    return invoker.invokeNativeJsonResponseAsync()
            .thenApply(handle -> ResponseEntity.ok(RawResponse.nativeResponse(handle.nativeId())));
}
```

This keeps the provider JSON body in Rust native memory and sends only a small response id through Java. Use the older `invokeAsync().thenApply(bytes -> RawResponse.json(bytes))` path when the Java handler must inspect, transform, validate, or log the response bytes.

In `0.9.0`, if a call is cancelled, expires, or its client closes
before the native response arrives, the callback rejects that response. The
existing ABI 7 failure path then releases its native body immediately. This adds
no worker or cleanup queue and does not change the handler API.
This releases response ownership; the native allocator may retain freed pages.
It does not run allocator trimming on the request path or guarantee an immediate RSS drop.

### 4. Generate The Native Client At Build Time (Recommended)

Add the small build-only classifier to the consuming application. `provided` keeps it out of the
runtime dependency surface:

```xml
<dependency>
  <groupId>com.reactor</groupId>
  <artifactId>java-rust-dubbo</artifactId>
  <version>0.9.2</version>
  <classifier>codegen</classifier>
  <scope>provided</scope>
</dependency>
```

Add the build-only classifier to `annotationProcessorPaths`:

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

The codegen JAR discovers its processor automatically. Processor classes and service metadata are not
present in the production JAR.

Declare the contract once:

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

Inject the generated client into the handler:

```java
@RestController("/api/v1/catalog")
final class CatalogHandler {
    private final CatalogClient catalog;

    CatalogHandler(CatalogClient catalog) {
        this.catalog = catalog;
    }
}
```

`@EnableNativeDubboClients` generates one bounded transport lifecycle and one bean for each declared
client. Repeating `@GenerateNativeDubboClient` does not create one transport per interface.
Use it together with at least one `@GenerateNativeDubboClient` declaration. The build fails early if
the enable annotation has no client contract or if a generated configuration name is not a valid
Java identifier.

`enabledProperty`, `havingValue`, and `matchIfMissing` control client-bean registration at startup.
The generated bean method carries the same framework condition as the handler that needs it. A
disabled client is not created and does not add a branch to every RPC call. Inject the client through
`Optional<T>` only when the owning component itself must remain active in both modes.

For the smallest static-provider artifact, make the transport contract explicit:

```java
@EnableNativeDubboClients(
        discoveryProperty = "sample.dubbo.discovery",
        staticOnly = true)
@GenerateNativeDubboClient(
        service = CatalogProviderApi.class,
        generatedName = "CatalogClient")
final class NativeStaticClients {}
```

`staticOnly=true` rejects ZooKeeper discovery during startup. Pair it with the `native-static`
classifier and a Maven profile that physically excludes full-Dubbo and ZooKeeper sources. A runtime
property alone is useful for one general artifact, but it cannot remove unused classes from that
artifact.

The generated class exposes exact methods such as `nestedCatalogJsonAsync()` and, for supported
signatures, `nestedCatalogJsonNativeJsonAsync()`. The latter returns `NativeResponseHandle` and avoids
materializing the provider JSON body as a Java `byte[]` when the REST endpoint only passes it through.

| Dubbo method signature | Generated async API |
| --- | --- |
| `byte[] read()` | `readAsync()` and `readNativeJsonAsync()` |
| `byte[] read(byte[] request)` | Both APIs; request encoding stays in Rust |
| `byte[] update(long id, byte[] request)` | Both APIs; request encoding stays in Rust |
| `byte[] find(int id)` | Both APIs; exact `int` encoding in Rust (unreleased) |
| `byte[] find(long id)` | Both APIs; exact `long` encoding in Rust (unreleased) |
| `byte[] filter(boolean enabled)` | Both APIs; boolean encoding in Rust (unreleased) |
| A supported record or `List<Record>` result | Both APIs; the native helper converts the Hessian response to JSON in Rust (unreleased) |
| Supported record/list arguments and a JSON `byte[]` or supported typed result | Both APIs; generated accessors pack arguments, Rust encodes Hessian (unreleased) |
| Other result types | Regular `...Async()`; Java Hessian codec remains in use |

The primitive fast path requires the exact declared `int`, `long`, or `boolean` signature.
It does not widen `int` to `long` or convert `short`. A boxed `Long` uses the generated schema
path described below, not the primitive overload. The regular typed API remains available. For
`byte[]` results, native JSON helpers require bytes that already contain JSON. They do not convert
arbitrary binary data to JSON. The supported-record path below uses a generated schema instead.
This selection happens at build time, not on each request.

The three single-primitive helpers are source changes pending release. They require the matching
Java package and rebuilt native library; an older Dubbo ABI 7 library alone does not provide the new
JNI export. Do not combine a new generated client with an older native file.

For a provider contract such as `byte[] customerJson(long id)`, pass the JSON through without
decoding it into a Java DTO:

```java
import com.reactor.rust.dubbo.http.DubboResponses;

// Inside a handler with an injected generated CustomerClient:
return DubboResponses.replyAsync(
        customerClient.customerJsonNativeJsonAsync(customerId),
        DubboResponses::ok);
```

Use `replyAsync` when forwarding an HTTP response. It releases a late native body if the HTTP
reply is cancelled. If you consume a handle manually, close or discard it on every exit path.
The existing native JSON contract represents a provider's null result as an empty body, not the
JSON literal `null`. Select the regular typed API when Java business logic needs the returned
fields. The forwarding helper does not move that business logic into Rust.

#### Forward A Record Or List Without A Java Response Graph (Unreleased)

Choose this path when the REST endpoint only forwards a provider result as JSON:

```java
public record CustomerView(long id, String name, boolean active) {}

public interface CustomerProviderApi {
    CustomerView find(long id);
    java.util.List<CustomerView> list(int limit);
}
```

Register this interface with `@GenerateNativeDubboClient` as shown above. In the handler,
use the generated helper instead of decoding and serializing the result in Java:

```java
return DubboResponses.replyAsync(
        customerClient.listNativeJsonAsync(20),
        DubboResponses::ok);
```

The processor generates a closed schema from the declared return type. Rust converts the
Hessian response to JSON on a completion worker, not on the network I/O loop. The response
stays native until HTTP delivery. A nullable schema result becomes the JSON literal `null`.

The initial subset supports `String`, `int`, `long`, `boolean`, `double`, their boxed forms,
records composed of those types, and supported lists. It does not provide a native helper
for maps, enums, arbitrary POJOs, recursive records, or nested lists. Their regular typed API
remains available. Collection size is bounded to 4,096 items. Schema limits are 16 KiB,
16 levels, and 64 fields per record. Each client retains at most 64 schemas. Expanded JSON,
including repeated Hessian references, must fit the configured response-size budget.

JSON property names come from the record components. Java JSON aliases, custom serializers,
and non-finite doubles are not supported on this forwarding path. Keep the regular typed
API when your endpoint needs those transformations or must inspect the result in Java.

#### Send Record Or List Arguments With The Native Encoder (Unreleased)

Use the same generated client when the provider accepts a closed record or list:

```java
public record CustomerQuery(String segment, int limit) {}
public interface CustomerSearchApi {
    java.util.List<CustomerView> search(CustomerQuery query);
}

// Inside a handler with the generated client injected:
return DubboResponses.replyAsync(
        customerSearchClient.searchNativeJsonAsync(new CustomerQuery("active", 20)),
        DubboResponses::ok);
```

Validate the query in Java before calling the client. Generated accessors write only the
declared fields into a bounded binary buffer. There is no reflective field lookup or
per-call `Object[]` on this generated path. JNI copies the live range; Rust writes Hessian,
including record definitions, lists, nulls and UTF-16 string content. This is not zero-copy.
The input uses the scalar/record/list subset described above. Nested lists, maps, enums,
recursive records and arbitrary POJOs keep the ordinary typed API.

The immutable Rust call plan retains the method metadata once, not on every call. It belongs
to the client and is released with it. Each client allows up to 64 schemas and 64 request
plans; a plan's encoded method metadata is limited to 16 KiB. Request buffers retain at most
two 4 KiB arrays process-wide (8 KiB total). Larger arrays are discarded, and used bytes are
cleared when returned. A request is limited to 16 MiB and 65,536 visited values; lists are
limited to 4,096 elements. The JNI copy completes before the writer is returned to the pool.

Unsupported input with a supported response schema can still use Java Hessian request
encoding and native response conversion. That compatibility path borrows at most two request
codecs. Its default retained buffer cap is 4 KiB per codec; large buffers are discarded.
The synchronous compatibility encoder still returns an owned, exact-sized array. Ordinary
typed responses still create Java values when business logic needs them.

The request-buffer settings are `reactor.dubbo.hessian.request-buffer-initial-bytes`
(default `256`) and `reactor.dubbo.hessian.request-buffer-retain-max-bytes` (default `4096`).
These two settings apply to the Java Hessian compatibility encoder, not the generated native
request writer's fixed pool. The second setting limits retained request-buffer capacity, not the allowed RPC size or
the whole Hessian codec's memory. Requests larger than this threshold still work within
the RPC limits; their buffers are discarded after use. Do not raise retention for an
occasional large request. Measure it only when sustained request size justifies reuse.

These changes require the matching Java package and rebuilt native file. ABI 7 is unchanged,
but older ABI 7 binaries do not contain the new exports. This is an explicit API selection;
existing callers and published packages are not changed by these source updates.

BEST: use generation for stable Dubbo interfaces. It removes handwritten descriptor and retry
boilerplate without adding runtime magic. ACCEPTABLE: use the manual API below for dynamic or unusual
embedded integrations. ANTI-PATTERN: create a reflective proxy or resolve method descriptors on every
request.

The generator includes methods inherited from parent interfaces. Contract validation also runs at
build time. Overloaded methods, `void` methods, generic service interfaces, and unresolved generic
method types are rejected with a compiler error. Keep the Dubbo transport contract explicit and
non-generic; use concrete records, primitives, strings, collections, or `byte[]` payloads.

### 5. Manual Client Wiring (Supported Alternative)

Create the consumer once and reuse it. Do not create a Dubbo client per request.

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

Important points:

- The `NativeDubboConsumerClient` is application-scoped.
- The method invoker is created once and reused.
- `client.close()` releases native clients, connections, and watcher resources.

### 6. Wrap The Invoker In A Java Client

This wrapper keeps the rest of your application clean. Your handlers and services do not need to know about Dubbo internals.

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

Use `invoke()` for simple synchronous service code.

Use `invokeAsync()` when your REST framework handler can return `CompletionStage`. That keeps request workers from waiting on the Dubbo response.

### 7. Use It From A Handler Or Service

#### Owned REST Responses (0.9.2)

The following adapter is included in Dubbo `0.9.2`. It requires the optional
REST integration and matching REST/platform `4.8.2` native package. Example with an owned native JSON body:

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

`DubboResponses.ok(handle)` transfers ownership with HTTP `200`; `created(handle)` uses `201`.
`reply(handle)` preserves the handle's status; `reply(ResponseEntity<NativeResponseHandle>)` preserves
the application's explicit status and headers. Native body bytes remain in Rust. Transfer a transient
handle only once; do not extract/reuse its ID or apply these ownership helpers to a permanent response.

With the unreleased REST APT, the equivalent handler can return the carrier directly:

```java
@GetMapping("/api/v1/catalog")
public CompletionStage<NativeResponseHandle> catalog() {
    return catalogClient.nestedCatalogNativeJsonAsync();
}
```

Use `com.reactor.rust.dubbo.NativeResponseHandle` and `java.util.concurrent.CompletionStage`.
This is the native JSON handle type; there is no separate `NativeJsonHandle` API. APT also adapts
sync and `ResponseEntity<NativeResponseHandle>` returns without reflection on the request path.
Package generated startup registration; no mandatory core dependency on Dubbo is introduced.

`replyAsync(source, DubboResponses::reply)` does not cancel the source RPC when HTTP is cancelled.
The bounded RPC deadline remains active; a late owned response is closed when it cannot be delivered.
Normal writes consume ownership; abort/error cleanup releases it. Do not replace this adapter with
a cancellable `thenApply` chain. Buffer retry rewrites the existing result: it neither repeats the
provider operation nor automatically caches response bytes.

K-001 keeps JNI primary. Dubbo ABI `7` and REST ABI `29` signatures remain unchanged; additive cleanup
exports are included in the coordinated REST 4.8.2 native package. Updating Java alone
does not upgrade a manually configured native library. Compatibility receipts describe platform coverage.

If the provider is down or overloaded, handle the failed future and return a controlled HTTP response from your application layer.

### 8. Add A Route-Level Limit

Native limits protect the Dubbo client. Your HTTP route should also have its own concurrency policy.

Use a small route-level bulkhead when low RSS matters. Use a larger but still bounded limit for balanced throughput. Avoid unbounded queues.

### 9. Verify Before Production

Before shipping:

- Start the app with Dubbo disabled and measure RSS.
- Start the app with Dubbo enabled and measure RSS.
- Call the Dubbo endpoint under c64, c256, c512, and c1000 load.
- Restart the provider and confirm reconnect behavior.
- Make the provider slow and confirm timeout behavior.
- Confirm shutdown releases the native client.

## Configuration Reference

All properties start with `reactor.dubbo.`.

Values can come from a supplied `Properties` object, Java system properties, or environment variables. System properties and environment variables override the supplied `Properties`.

For environment variables, use uppercase and replace `.` / `-` with `_`.

Example:

```text
REACTOR_DUBBO_TIMEOUT_MS=1000
REACTOR_DUBBO_NATIVE_ASYNC_WORKERS=8
```

### Basic Properties

| Property | Default | What It Does | When To Change It |
| --- | ---: | --- | --- |
| `reactor.dubbo.application-name` | `rust-java-rest-dubbo-consumer` | Name used by the consumer. Mostly useful for diagnostics and official-mode metadata. | Change it to your service name, for example `orders-api`. |
| `reactor.dubbo.transport` | `native` | Chooses the transport. `native` uses Rust; `official` uses the optional Apache Dubbo stack. | Keep `native` for low RSS. Use `official` only when you need full Dubbo behavior. |
| `reactor.dubbo.providers` | empty | Static provider list in `host:port,host2:port` format. When set, `NativeDubboConsumerClient` skips Java ZooKeeper discovery. | Set this in Kubernetes/service-DNS/sidecar mode. This is the simplest low-RSS path. |
| `reactor.dubbo.registry-address` | `zookeeper://127.0.0.1:2181` | ZooKeeper address used only when `providers` is empty. | Change it only if you want ZooKeeper discovery. |
| `reactor.dubbo.registry-root` | `dubbo` | Root path for provider nodes in ZooKeeper. | Change it if your Dubbo providers are registered under a custom root. |
| `reactor.dubbo.registry-check` | `false` | Controls whether registry availability should be treated as startup-critical in discovery mode. | Keep `false` for rolling deployments. Use readiness checks if startup must fail when registry is missing. |

### Call Behavior

| Property | Default | What It Does | When To Change It |
| --- | ---: | --- | --- |
| `reactor.dubbo.timeout-ms` | `1000` | Per-call timeout. It bounds how long the consumer waits for a provider response. | Lower it for strict p99. Raise it only if the provider normally needs more time. |
| `reactor.dubbo.retries` | `0` | Number of extra attempts after a failed call. | Keep `0` unless the provider method is idempotent. Retries can multiply load and increase p99. |
| `reactor.dubbo.check` | `false` | Controls whether a reference should require provider availability during startup. | Keep `false` for rolling provider restarts. Add application readiness checks if the dependency is mandatory. |
| `reactor.dubbo.lazy` | `false` | Indicates lazy reference behavior for official-style compatibility. Native static mode still creates the native client when the reference is used. | Use only if you need delayed reference behavior. |
| `reactor.dubbo.protocol` | `dubbo` | Protocol name expected by classic Dubbo providers. | Usually do not change. |
| `reactor.dubbo.serialization` | `hessian2` | Serialization name used by classic Dubbo. | Keep `hessian2` for current native mode. |
| `reactor.dubbo.cluster` | `failfast` | Supported values are `failfast` and `failover`. | Use `failfast` for predictable latency. Use `failover` only for idempotent calls. |
| `reactor.dubbo.loadbalance` | `random` | Supported values are `random` and `roundrobin`. | Use `random` by default. Use `roundrobin` when you want simple even distribution. |

### Native Resource Limits

| Property | Default | What It Does | When To Change It |
| --- | ---: | --- | --- |
| `reactor.dubbo.max-inflight` | `32` | Max concurrent native Dubbo calls per reference. This is a bulkhead. | Lower it for low RSS and fail-fast behavior. Raise it only with enough provider capacity. |
| `reactor.dubbo.max-response-bytes` | `8388608` | Max Dubbo response frame size accepted by native mode. | Raise it only if your provider really returns larger payloads. Prefer streaming or smaller responses when possible. |
| `reactor.dubbo.native-connections-per-endpoint` | `1` | Max keepalive TCP connections per provider endpoint. One connection carries one in-flight call at a time. | Use `2` for a measured two-lane DB write path. Balanced throughput may use more only after a provider-capacity gate. |
| `reactor.dubbo.native-max-idle-connections-per-endpoint` | `1` | Max completed connections retained for reuse per endpoint. | Keep it at or below `native-connections-per-endpoint`. Lower it when idle RSS matters. |
| `reactor.dubbo.native-idle-connection-ttl-ms` | `30000` | Drops an idle pooled connection before reuse after this age. Older idle sockets are reconnected before request bytes are sent. | Keep `30000` unless the provider closes idle connections sooner. Then choose a smaller value than the provider idle timeout. Valid range: `1000..3600000`. |
| `reactor.dubbo.native-async-workers` | `1` | Native worker count used for async Dubbo calls. | Low RSS can keep this small. Raise it with the connection count only after load tests. |
| `reactor.dubbo.native-async-queue-capacity` | `32` | Bounded queue for native async calls. If full, calls fail fast instead of growing memory. | Keep bounded. Raise together with workers and route-level limits. |
| `reactor.dubbo.native-async-transport` | `blocking` | Async execution model. `blocking` uses the smallest worker model; `tokio-demux` uses Rust async request-id demux over provider connections. | Use `blocking` for lowest RSS and low traffic. Use `tokio-demux` for read-heavy/high-concurrency routes after a Docker RSS + p99 gate. |
| `reactor.dubbo.native-thread-stack-bytes` | `262144` | Stack size for native Dubbo worker and Tokio threads. Valid range: `131072..8388608`. | Keep `262144` for memory-first profiles. Raise only after a stack-overflow proof; lowering requires full route smoke tests. |

Transport selection is exclusive per native client. `blocking` allocates blocking endpoint pools and
no async endpoint pools. `tokio-demux` allocates async endpoint pools and no blocking endpoint pools;
the synchronous Java facade bridges to that same Tokio runtime. Verify this with
`nativeDubboBlockingEndpointPools` and `nativeDubboAsyncEndpointPools` metrics. Do not enable both
resource models to hide overload.

Blocking transport validates a connection that has been idle for at least 100 ms before reuse. A
closed provider socket is discarded before the request starts. The client never blindly retries a
write after request bytes may have been sent. Watch `nativeDubboIdleConnectionsExpired`,
`nativeDubboIdleConnectionValidations`, `nativeDubboStaleIdleConnectionsDiscarded`, and
`nativeDubboStaleConnectionRetries` when testing provider restarts.

### ZooKeeper And Official-Mode Properties

| Property | Default | What It Does | When To Change It |
| --- | ---: | --- | --- |
| `reactor.dubbo.registry-timeout-ms` | `3000` | Timeout for ZooKeeper connection/operations. | Change only in ZooKeeper discovery mode. |
| `reactor.dubbo.registry-session-timeout-ms` | `30000` | ZooKeeper session timeout. | Change only if your registry environment requires it. |
| `reactor.dubbo.connections` | `1` | Official-mode connection setting. Native mode uses `native-connections-per-endpoint` instead. | Mostly relevant for official mode. |
| `reactor.dubbo.share-connections` | `1` | Official-mode shared connection setting. | Mostly relevant for official mode. |
| `reactor.dubbo.refer-thread-num` | `1` | Worker count for provider refresh in ZooKeeper mode. It is not a request worker pool. | Keep small unless you have many references refreshing at once. |
| `reactor.dubbo.runtime-profile` | `micro-dubbo` | Descriptive profile value. Host applications may map it to runtime presets. | Use `micro-dubbo` or `balanced-dubbo` according to your measured deployment profile. |

## Suggested Starting Profiles

Micro Dubbo / lowest RSS:

```properties
reactor.dubbo.runtime-profile=micro-dubbo
reactor.dubbo.transport=native
reactor.dubbo.providers=provider-1:20880
reactor.dubbo.retries=0
reactor.dubbo.timeout-ms=800
reactor.dubbo.max-inflight=32
reactor.dubbo.native-connections-per-endpoint=1
reactor.dubbo.native-idle-connection-ttl-ms=30000
reactor.dubbo.native-async-workers=1
reactor.dubbo.native-async-queue-capacity=32
```

Balanced:

```properties
reactor.dubbo.runtime-profile=balanced-dubbo
reactor.dubbo.transport=native
reactor.dubbo.providers=provider-1:20880,provider-2:20880
reactor.dubbo.retries=0
reactor.dubbo.timeout-ms=1200
reactor.dubbo.max-inflight=512
reactor.dubbo.native-connections-per-endpoint=16
reactor.dubbo.native-async-workers=8
reactor.dubbo.native-async-queue-capacity=1024
```

Use micro Dubbo when memory is the first priority and overload can return controlled 503 responses.

Use balanced when Dubbo throughput matters more and you have enough provider capacity.

## Native Mode vs Official Mode

Native mode is the default because it keeps the hot JVM smaller. It avoids loading the official Dubbo `ReferenceConfig`, registry directory, official remoting, Netty, Java ZooKeeper client, Hessian Lite on the hot no-arg `byte[]` path, config-center, metadata-center, tracing, metrics modules, and extra transport codecs.

Official mode is still useful when correctness depends on full Dubbo behavior. Use `DubboConsumers`/`DubboConsumerClient` only for this compatibility path. If you use official mode, add the required optional dependencies explicitly and expect higher RSS.

## Current Native-Mode Limits

Native mode is intentionally focused. It does not currently implement:

- Dubbo config-center and metadata-center.
- Consumer registration under `/consumers`.
- Official Dubbo routers and governance rules.
- Triple, REST protocol, HTTP/2, callbacks, generic invocation, or full official filter-chain behavior.
- Multiplexed request demux over a single Dubbo connection.

For many REST-to-Dubbo consumer cases this is enough. If your system depends on the missing features, use official mode or put a full Dubbo integration service behind a smaller REST process.

## Production Checklist

- Prefer generated clients; keep manual invoker wiring for deliberately unsupported contracts.
- Use static Kubernetes Service DNS unless registry semantics are a real requirement.
- Keep retries at `0` for commands unless the operation is explicitly idempotent.
- Bound timeout, max in-flight calls, queue capacity, connections, and route admission together.
- Return native handles only when Java does not need to inspect or transform the body.
- Expose dependency readiness separately from process liveness.
- Test provider restart, endpoint removal, c64/c256 load, p99, `503`, RSS, and post-idle retention.
- Use official mode when correctness requires an unsupported governance feature; do not emulate it
  partially in business code.

## Glossary

| Term | Meaning |
| --- | --- |
| Discovery | How the consumer receives provider addresses |
| Static discovery | A configured address or Service DNS; it may still represent many replicas |
| Native mode | Rust transport with the deliberately small supported Dubbo feature set |
| Official mode | Apache Dubbo client runtime with its broader compatibility and larger JVM surface |
| Demux | Matching an asynchronous response to its request id |
| Bulkhead | A concurrency boundary that stops one dependency from consuming all capacity |
| Native response handle | A response id that lets HTTP send a Rust-resident provider body without a Java `byte[]` |

## Build

## Documentation

- [Production Guide](docs/PRODUCTION_GUIDE.md)
- [Release Notes](docs/RELEASE_NOTES_v0.9.2.md)
- [Turkish README](README.tr.md)
