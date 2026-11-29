package com.reactor.rust.dubbo.provider;

import com.reactor.rust.dubbo.nativeprovider.codegen.NativeProviderProcessor;
import java.net.URI;
import java.nio.file.Path;
import java.util.*;
import javax.tools.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class NativeProcessorTest {
    @TempDir Path temp;
    @Test void cyclicRecordsRejectedAtCompileTime() { rejects("public record Node(Node next) {} public interface S { Node read(); }", "Cyclic DTO"); }
    @Test void futureAndReflectiveBeansRejectedAtCompileTime() { rejects("public interface S { java.util.concurrent.CompletableFuture<String> read(); }", "Unsupported static codec type"); }
    @Test void overloadedMethodsRejectedAtCompileTime() { rejects("public interface S { int read(int x); int read(long x); }", "Overloaded"); }
    @Test void ambiguousMapKeyRejectedAtCompileTime() { rejects("public interface S { java.util.Map<Long,String> read(); }", "Only Map<String,V>"); }
    @Test void concreteStaticRecordsAcceptedWithoutRuntimeReflection() {
        var result = compile("public record Data(String name, Long id) {} public interface S { Data read(Data input); }");
        assertTrue(result.success, result.errors);
    }
    @Test void rawListRejectedAtCompileTime() {
        rejects("public interface S { java.util.List read(); }", "List requires concrete element type");
    }
    @Test void wildcardListRejectedAtCompileTime() {
        rejects("public interface S { java.util.List<? extends String> read(); }", "Unsupported static codec type");
    }
    @Test void objectResultRejectedWithoutReflectiveFallback() {
        rejects("public interface S { Object read(); }", "Unsupported static codec type");
    }
    @Test void mutableBeanRejectedWithoutReflectiveFallback() {
        rejects("public static final class Data { public String text; } public interface S { Data read(); }", "Unsupported static codec type");
    }
    @Test void decimalRejectedAtCompileTime() {
        rejects("public interface S { java.math.BigDecimal read(); }", "Unsupported static codec type");
    }
    @Test void temporalResultRejectedAtCompileTime() {
        rejects("public interface S { java.time.Instant read(); }", "Unsupported static codec type");
    }
    @Test void optionalResultRejectedAtCompileTime() {
        rejects("public interface S { java.util.Optional<String> read(); }", "Unsupported static codec type");
    }
    @Test void nonByteArrayRejectedAtCompileTime() {
        rejects("public interface S { int[] read(); }", "Unsupported static codec type");
    }
    @Test void genericRecordRejectedAtCompileTime() {
        rejects("public record Data<T>(T value) {} public interface S { Data<String> read(); }", "Generic records are not supported");
    }
    @Test void genericMethodRejectedAtCompileTime() {
        rejects("public interface S { <T> T read(); }", "Generic methods are not supported");
    }
    @Test void nestedRecordEnumListAndMapGenerateTypedCode() throws java.io.IOException {
        var result = compile("public enum State { NEW, ACTIVE } "
                + "public record Item(String text, Long id, State state) {} "
                + "public record Page(java.util.List<Item> rows, java.util.Map<String,java.util.List<Item>> index) {} "
                + "public interface S { Page read(Page input); }");
        assertTrue(result.success, result.errors);
        String generated = java.nio.file.Files.readString(temp.resolve("proof/Bind__NativeProvider.java"));
        assertTrue(generated.contains("new proof.Definition.Item("));
        assertTrue(generated.contains("new proof.Definition.Page("));
        assertTrue(generated.contains("NativeProviderCodec.collectionSize(size,4096);java.util.ArrayList"));
        assertTrue(generated.contains("case null -> throw new DubboCodecException(\"Null enum constant\")"));
        assertFalse(generated.contains("java.lang.reflect"));
        assertFalse(generated.contains("readObject("));
        assertFalse(generated.contains("writeObject("));
    }
    private void rejects(String declarations, String expected) {
        var result = compile(declarations); assertFalse(result.success); assertTrue(result.errors.contains(expected), result.errors);
    }
    private Result compile(String declarations) {
        String source = "package proof; import com.reactor.rust.dubbo.provider.GenerateNativeProvider; public class Definition { "
                + declarations + " } @GenerateNativeProvider(service=Definition.S.class) final class Bind {}";
        var compiler = ToolProvider.getSystemJavaCompiler(); assertNotNull(compiler);
        var diagnostics = new DiagnosticCollector<JavaFileObject>();
        var file = new SimpleJavaFileObject(URI.create("string:///proof/Definition.java"), JavaFileObject.Kind.SOURCE) {
            @Override public CharSequence getCharContent(boolean ignore) { return source; }
        };
        try (var manager = compiler.getStandardFileManager(diagnostics, null, null)) {
            var task = compiler.getTask(null, manager, diagnostics, List.of("--release", "21", "-classpath", System.getProperty("java.class.path"),
                    "-d", temp.toString(), "-s", temp.toString()), null, List.of(file));
            task.setProcessors(List.of(new NativeProviderProcessor()));
            boolean success = task.call(); return new Result(success, diagnostics.getDiagnostics().toString());
        } catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
    }
    private record Result(boolean success, String errors) {}
}
