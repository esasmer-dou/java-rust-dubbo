package com.reactor.rust.dubbo.codegen;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.JavaCompiler;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NativeDubboClientProcessorTest {

    @TempDir
    Path tempDir;

    @Test
    void generatesDirectAsyncInvokersWithoutRuntimeProxy() throws Exception {
        Path sourceDir = Files.createDirectories(tempDir.resolve("src/generated/fixture"));
        Path generatedDir = Files.createDirectories(tempDir.resolve("generated"));
        Path classesDir = Files.createDirectories(tempDir.resolve("classes"));
        Path source = sourceDir.resolve("ClientDefinition.java");
        Files.writeString(source, """
                package generated.fixture;

                import com.reactor.rust.dubbo.codegen.GenerateNativeDubboClient;
                import java.util.List;

                @GenerateNativeDubboClient(
                        service = ClientDefinition.Service.class,
                        generatedName = "GeneratedClient",
                        retryReads = true,
                        retryProperty = "sample.retry",
                        exposeMetrics = true,
                        version = "0.0.0")
                public final class ClientDefinition {
                    public interface BaseService {
                        String inheritedName(long id);
                    }

                    public interface Service extends BaseService {
                        byte[] load(long id);
                        List<String> names(int limit);
                        boolean exists(long id);
                    }

                    @GenerateNativeDubboClient(
                            service = Service.class,
                            generatedName = "NoRetryClient")
                    static final class NoRetryDefinition {}
                }
                """, StandardCharsets.UTF_8);

        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        try (StandardJavaFileManager files = compiler.getStandardFileManager(null, null, StandardCharsets.UTF_8)) {
            JavaCompiler.CompilationTask task = compiler.getTask(
                    null,
                    files,
                    null,
                    List.of(
                            "--release", "21",
                            "-classpath", System.getProperty("java.class.path"),
                            "-d", classesDir.toString(),
                            "-s", generatedDir.toString()),
                    null,
                    files.getJavaFileObjects(source.toFile()));
            task.setProcessors(List.of(new NativeDubboClientProcessor()));
            assertTrue(task.call());
        }

        String generated = Files.readString(
                generatedDir.resolve("generated/fixture/GeneratedClient.java"),
                StandardCharsets.UTF_8);
        assertTrue(generated.contains("NativeDubboMethodInvoker<byte[]> load"));
        assertTrue(generated.contains("NativeDubboMethodInvoker<java.util.List<java.lang.String>> names"));
        assertTrue(generated.contains("NativeDubboMethodInvoker<java.lang.Boolean> exists"));
        assertTrue(generated.contains("NativeDubboMethodInvoker<java.lang.String> inheritedName"));
        assertTrue(generated.contains("inheritedNameAsync(long id)"));
        assertTrue(generated.contains("client.method(spec, \"exists\", java.lang.Boolean.class, long.class)"));
        assertTrue(generated.contains(
                "support.referenceBuilder(generated.fixture.ClientDefinition.Service.class)"
                        + ".version(\"0.0.0\").build()"));
        assertTrue(generated.contains("loadAsync(long id)"));
        assertTrue(generated.contains("loadNativeJsonAsync"));
        assertTrue(Files.exists(classesDir.resolve("generated/fixture/GeneratedClient.class")));
        assertTrue(generated.contains("if (!retryReads)"));
        assertTrue(generated.contains("import com.reactor.rust.dubbo.policy.DubboReadRetry;"));
        assertTrue(generated.contains("return client.nativeMetricsJson()"));

        String noRetry = Files.readString(
                generatedDir.resolve("generated/fixture/NoRetryClient.java"),
                StandardCharsets.UTF_8);
        assertFalse(noRetry.contains("DubboReadRetry"));
    }

    @Test
    void compilesOnlySupportedNativeJsonSignaturesAndKeepsTypedMethods() throws Exception {
        Path sourceDir = Files.createDirectories(tempDir.resolve("signatures-src/generated/fixture"));
        Path generatedDir = Files.createDirectories(tempDir.resolve("signatures-generated"));
        Path classesDir = Files.createDirectories(tempDir.resolve("signatures-classes"));
        Path source = sourceDir.resolve("Signatures.java");
        Files.writeString(source, """
                package generated.fixture;
                import com.reactor.rust.dubbo.codegen.GenerateNativeDubboClient;
                @GenerateNativeDubboClient(service = Signatures.Service.class, retryReads = true)
                public final class Signatures {
                    public record Command(String name) {}
                    public interface Service {
                        byte[] noArgs();
                        byte[] binary(byte[] request);
                        byte[] update(long id, byte[] request);
                        byte[] byId(long id);
                        byte[] byLimit(int limit);
                        byte[] enabled(boolean active);
                        byte[] boxedSingle(Long id);
                        byte[] narrow(short id);
                        byte[] byName(String name);
                        byte[] record(Command request);
                        byte[] widened(int id, byte[] request);
                        byte[] boxed(Long id, byte[] request);
                        byte[] extra(long id, byte[] request, boolean active);
                        byte[] objectArray(Byte[] request);
                        byte[] matrix(byte[][] request);
                        Byte[] boxedResult();
                        java.util.List<Command> list(Command request);
                        Command one(int id);
                        byte[] nested(java.util.List<Command> _nativewriter, Command _writer);
                        java.util.Map<String, Command> unsupportedMap();
                        Recursive unsupportedRecursive();
                    }
                    public record Recursive(Recursive next) {}
                }
                """, StandardCharsets.UTF_8);

        DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        try (StandardJavaFileManager files = compiler.getStandardFileManager(
                diagnostics, null, StandardCharsets.UTF_8)) {
            JavaCompiler.CompilationTask task = compiler.getTask(
                    null, files, diagnostics,
                    List.of("--release", "21", "-classpath", System.getProperty("java.class.path"),
                            "-d", classesDir.toString(), "-s", generatedDir.toString()),
                    null, files.getJavaFileObjects(source.toFile()));
            task.setProcessors(List.of(new NativeDubboClientProcessor()));
            assertTrue(task.call(), () -> diagnostics.getDiagnostics().toString());
        }

        String generated = Files.readString(
                generatedDir.resolve("generated/fixture/SignaturesGenerated.java"), StandardCharsets.UTF_8);
        for (String method : List.of("noArgs", "binary", "update", "byId", "byLimit", "enabled", "list", "one",
                "boxedSingle", "byName", "record", "nested")) {
            assertTrue(generated.contains(method + "NativeJsonAsync("), method);
        }
        for (String method : List.of("narrow", "widened", "boxed", "extra",
                "objectArray", "matrix", "boxedResult", "unsupportedMap", "unsupportedRecursive")) {
            assertFalse(generated.contains(method + "NativeJsonAsync("), method);
            assertTrue(generated.contains(method + "Async("), method);
        }
        assertTrue(Files.exists(classesDir.resolve("generated/fixture/SignaturesGenerated.class")));
        assertTrue(generated.contains("objectArray.invokeAsync((Object) request)"));
        assertTrue(generated.contains("matrix.invokeAsync((Object) request)"));
        assertTrue(generated.contains("binary.invokeAsync((Object) request)"));
        assertTrue(generated.contains("list.invokeNativeEncodedJsonResponseAsync("));
        assertTrue(generated.contains("_native_writer.list(_native_list0)"));
        assertFalse(generated.contains("list.invokeNativeTypedJsonResponseAsync("));
        assertTrue(generated.contains("Signatures$Command"));
        assertFalse(diagnostics.getDiagnostics().stream().anyMatch(d ->
                d.getMessage(null).contains("non-varargs call")), () -> diagnostics.getDiagnostics().toString());
    }

    @Test
    void rejectsGenericServiceContractsAtBuildTime() throws Exception {
        Path sourceDir = Files.createDirectories(tempDir.resolve("generic-src/generated/fixture"));
        Path generatedDir = Files.createDirectories(tempDir.resolve("generic-generated"));
        Path classesDir = Files.createDirectories(tempDir.resolve("generic-classes"));
        Path source = sourceDir.resolve("GenericClientDefinition.java");
        Files.writeString(source, """
                package generated.fixture;

                import com.reactor.rust.dubbo.codegen.GenerateNativeDubboClient;

                @GenerateNativeDubboClient(service = GenericClientDefinition.Service.class)
                public final class GenericClientDefinition {
                    public interface Service<T> {
                        T load(long id);
                    }
                }
                """, StandardCharsets.UTF_8);

        DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        try (StandardJavaFileManager files = compiler.getStandardFileManager(
                diagnostics, null, StandardCharsets.UTF_8)) {
            JavaCompiler.CompilationTask task = compiler.getTask(
                    null,
                    files,
                    diagnostics,
                    List.of(
                            "--release", "21",
                            "-proc:only",
                            "-classpath", System.getProperty("java.class.path"),
                            "-d", classesDir.toString(),
                            "-s", generatedDir.toString()),
                    null,
                    files.getJavaFileObjects(source.toFile()));
            task.setProcessors(List.of(new NativeDubboClientProcessor()));
            assertFalse(task.call());
        }

        assertTrue(diagnostics.getDiagnostics().stream()
                .anyMatch(diagnostic -> diagnostic.getMessage(null)
                        .contains("generic service interfaces are not supported")));
    }

    @Test
    void generatesMultipleClientsFromOneDeclarativeDefinition() throws Exception {
        Path sourceDir = Files.createDirectories(tempDir.resolve("repeatable-src/generated/fixture"));
        Path generatedDir = Files.createDirectories(tempDir.resolve("repeatable-generated"));
        Path classesDir = Files.createDirectories(tempDir.resolve("repeatable-classes"));
        Path source = sourceDir.resolve("Clients.java");
        Files.writeString(source, """
                package generated.fixture;

                import com.reactor.rust.dubbo.codegen.EnableNativeDubboClients;
                import com.reactor.rust.dubbo.codegen.GenerateNativeDubboClient;

                @EnableNativeDubboClients(discoveryProperty = "sample.discovery", staticOnly = true)
                @GenerateNativeDubboClient(service = Clients.CatalogService.class)
                @GenerateNativeDubboClient(
                        service = Clients.CustomerService.class,
                        enabledProperty = "sample.surface",
                        havingValue = "full",
                        matchIfMissing = true)
                public final class Clients {
                    public interface CatalogService { byte[] catalog(); }
                    public interface CustomerService { boolean exists(long id); }
                }
                """, StandardCharsets.UTF_8);

        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        try (StandardJavaFileManager files = compiler.getStandardFileManager(null, null, StandardCharsets.UTF_8)) {
            JavaCompiler.CompilationTask task = compiler.getTask(
                    null,
                    files,
                    null,
                    List.of(
                            "--release", "21",
                            "-proc:only",
                            "-classpath", System.getProperty("java.class.path"),
                            "-d", classesDir.toString(),
                            "-s", generatedDir.toString()),
                    null,
                    files.getJavaFileObjects(source.toFile()));
            task.setProcessors(List.of(new NativeDubboClientProcessor()));
            assertTrue(task.call());
        }

        assertTrue(Files.exists(generatedDir.resolve("generated/fixture/CatalogServiceClient.java")));
        assertTrue(Files.exists(generatedDir.resolve("generated/fixture/CustomerServiceClient.java")));
        String configuration = Files.readString(
                generatedDir.resolve("generated/fixture/Clients__DubboConfiguration.java"));
        assertTrue(configuration.contains(".discoveryProperty(\"sample.discovery\")"));
        assertTrue(configuration.contains("support.requireStaticDiscovery()"));
        assertTrue(configuration.contains("support.staticConfig()"));
        assertTrue(configuration.contains("CatalogServiceClient.create(client, support)"));
        assertTrue(configuration.contains("CustomerServiceClient.create(client, support)"));
        assertTrue(configuration.contains(
                "@com.reactor.rust.annotations.RequiresProperty(name = \"sample.surface\", "
                        + "value = \"full\", matchIfMissing = true)"));
    }

    @Test
    void rejectsLifecycleWithoutAnyClientDeclaration() throws Exception {
        Path sourceDir = Files.createDirectories(tempDir.resolve("empty-src/generated/fixture"));
        Path generatedDir = Files.createDirectories(tempDir.resolve("empty-generated"));
        Path classesDir = Files.createDirectories(tempDir.resolve("empty-classes"));
        Path source = sourceDir.resolve("Clients.java");
        Files.writeString(source, """
                package generated.fixture;
                import com.reactor.rust.dubbo.codegen.EnableNativeDubboClients;
                @EnableNativeDubboClients
                public final class Clients {}
                """, StandardCharsets.UTF_8);

        DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        try (StandardJavaFileManager files = compiler.getStandardFileManager(
                diagnostics, null, StandardCharsets.UTF_8)) {
            JavaCompiler.CompilationTask task = compiler.getTask(
                    null,
                    files,
                    diagnostics,
                    List.of(
                            "--release", "21",
                            "-proc:only",
                            "-classpath", System.getProperty("java.class.path"),
                            "-d", classesDir.toString(),
                            "-s", generatedDir.toString()),
                    null,
                    files.getJavaFileObjects(source.toFile()));
            task.setProcessors(List.of(new NativeDubboClientProcessor()));
            assertFalse(task.call());
        }

        assertTrue(diagnostics.getDiagnostics().stream()
                .anyMatch(diagnostic -> diagnostic.getMessage(null)
                        .contains("requires at least one @GenerateNativeDubboClient")));
    }
}
