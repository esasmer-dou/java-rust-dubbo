package com.reactor.rust.dubbo.provider;

import com.reactor.rust.bridge.NativeBridge;
import com.reactor.rust.dubbo.NativeDubboBridge;
import com.reactor.rust.dubbo.NativeResponseHandle;
import com.reactor.rust.dubbo.http.DubboResponses;
import com.reactor.rust.dubbo.sample.CatalogJsonService;
import com.reactor.rust.dubbo.sample.CustomerCommandService;
import com.reactor.rust.dubbo.sample.dto.CreateCustomerCommand;
import com.reactor.rust.dubbo.sample.dto.CustomerMutationResult;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import static org.junit.jupiter.api.Assertions.*;

/** Two real JNI engines, existing generated services, no test Hessian peer or codec. */
@Execution(ExecutionMode.SAME_THREAD)
public class NativeClientInteropTest {
    private static final byte[] JSON = "{\"city\":\"\u0130stanbul\",\"name\":\"\u00c7a\u011fr\u0131 \ud83d\ude80\"}".getBytes(StandardCharsets.UTF_8);
    private static final Pattern RESPONSES = Pattern.compile("\"static_responses\":\\{\"count\":(\\d+)");

    @Test void blockingAbiSevenClientCallsSharedAbiThreeProvider() throws Exception { runChild("blocking"); }
    @Test void demuxAbiSevenClientCallsSharedAbiThreeProvider() throws Exception { runChild("tokio-demux"); }

    private static void runChild(String transport) throws Exception {
        Path client = library("p05.client.native.path", "p05.client.native.sha256");
        Path provider = library("trackA.native.path", "p05.provider.native.sha256");
        assertFalse(Files.isSameFile(client, provider), "Client ABI7 and shared provider ABI3 need distinct artifacts");
        Path proof = Path.of(System.getProperty("p05.interop.proof.dir", "target/p05-interop-proof")).toAbsolutePath();
        Files.createDirectories(proof);
        Path log = proof.resolve(transport + ".log");
        assertFalse(Files.exists(log), "Preserve the previous interop log: " + log);
        String java = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", java).toString(),
                "-Xms16m", "-Xmx96m", "-Xshareclasses:none", "-XX:ActiveProcessorCount=1",
                "-Drust.lib.path=" + client, "-Dreactor.dubbo.native.path=" + provider,
                "-Dp05.client.native.path=" + client, "-Dp05.client.native.sha256=" + System.getProperty("p05.client.native.sha256"),
                "-DtrackA.native.path=" + provider, "-Dp05.provider.native.sha256=" + System.getProperty("p05.provider.native.sha256"),
                "-cp", System.getProperty("java.class.path"), NativeClientInteropTest.class.getName(), transport));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
        for (String name : List.of("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS")) builder.environment().remove(name);
        Process child = builder.start();
        try {
            assertTrue(child.waitFor(75, TimeUnit.SECONDS), "Interop child deadline: " + log);
            int exit = child.exitValue();
            Files.writeString(proof.resolve(transport + ".exit"), exit + "\n");
            String output = Files.readString(log);
            assertEquals(0, exit, () -> "Interop failed: " + log + "\n" + output.substring(Math.max(0, output.length() - 12000)));
            assertEquals(1, output.lines().filter(line -> line.equals("P05_INTEROP_PASS transport=" + transport
                    + " requests=21 handles=15 responseRegistry=0 providerContexts=0")).count(), output);
        } finally {
            if (child.isAlive()) { child.destroyForcibly(); assertTrue(child.waitFor(5, TimeUnit.SECONDS), "Interop child did not stop"); }
        }
    }

    public static void main(String[] args) throws Exception {
        assertEquals(1, args.length);
        String transport = args[0];
        assertTrue("blocking".equals(transport) || "tokio-demux".equals(transport));
        library("p05.client.native.path", "p05.client.native.sha256");
        library("trackA.native.path", "p05.provider.native.sha256");
        assertEquals(29, NativeBridge.nativeAbiVersion());
        String buildInfo = NativeBridge.nativeBuildInfo();
        assertTrue(buildInfo.contains("\ndubboAbi=7\n"), buildInfo);
        System.out.println("P05_CLIENT_BUILD_INFO\n" + buildInfo);
        NativeDubboBridge.configureAsync(1, 8, transport);
        int port;
        try (var free = new ServerSocket(0)) { port = free.getLocalPort(); }
        var customer = new Customer();
        var catalogs = new AtomicInteger();
        var catalogValue = new AtomicReference<byte[]>(JSON);
        int baseline = registeredResponses();
        assertEquals(0, baseline, "Fresh interop JVM must not own another response");
        var options = new NativeProviderFactory.Options(port, 1, 1, 2, 8192, 3000, 3000, 32);
        try (var provider = NativeProviderFactory.start(options, List.of(
                CatalogDefinition__NativeProvider.bind(() -> { catalogs.incrementAndGet(); return catalogValue.get(); }, PlainDubboProvider.ServiceExecutionConfig.bounded(1)),
                CustomerDefinition__NativeProvider.bind(customer, PlainDubboProvider.ServiceExecutionConfig.bounded(1))), null)) {
            int client = NativeDubboBridge.createClient(3000, 4, 8192, 1);
            try {
                assertEquals(1, NativeDubboBridge.updateProviders(client, "127.0.0.1:" + port));
                for (byte[] result : new byte[][]{JSON, null, new byte[0]}) {
                    catalogValue.set(result);
                    assertArrayEquals(result, (byte[]) NativeDubboBridge.invokeByteArrayNoArgs(client,
                            CatalogJsonService.class.getName(), CatalogDefinition__NativeProvider.CONTRACT.group(),
                            CatalogDefinition__NativeProvider.CONTRACT.version(), "getNestedCatalogJson", 3000));
                    assertArrayEquals(result, NativeDubboBridge.invokeByteArrayNoArgsAsync(client,
                            CatalogJsonService.class.getName(), CatalogDefinition__NativeProvider.CONTRACT.group(),
                            CatalogDefinition__NativeProvider.CONTRACT.version(), "getNestedCatalogJson", 3000).get(5, TimeUnit.SECONDS));
                    assertHandleReleased(NativeDubboBridge.invokeByteArrayNoArgsNativeJsonAsync(client,
                            CatalogJsonService.class.getName(), CatalogDefinition__NativeProvider.CONTRACT.group(),
                            CatalogDefinition__NativeProvider.CONTRACT.version(), "getNestedCatalogJson", 3000), baseline);
                }
                for (byte[] value : new byte[][]{null, new byte[0], JSON, new byte[]{0, -1, 7}, null}) {
                    customer.result.set(value == null || value.length == 0 ? value : JSON);
                    for (boolean withLong : new boolean[]{false, true}) {
                        int before = customer.calls.get();
                        assertHandleReleased(invoke(client, withLong, value), baseline);
                        assertEquals(before + 1, customer.calls.get(), "No callback replay");
                        assertArrayEquals(value, customer.last.get().value());
                        assertEquals(withLong ? Long.MIN_VALUE : 0, customer.last.get().id());
                        assertEquals(withLong ? "patchCustomerSegment" : "createCustomer", customer.last.get().method());
                    }
                }
                for (boolean withLong : new boolean[]{false, true}) {
                    var gate = new Gate(); customer.gate.set(gate);
                    int before = customer.calls.get();
                    var rpc = invoke(client, withLong, null);
                    var reply = DubboResponses.replyAsync(rpc, DubboResponses::ok);
                    try {
                        assertTrue(gate.entered.await(3, TimeUnit.SECONDS), "Actual generated provider callback must enter");
                        assertTrue(reply.cancel(false));
                        assertFalse(rpc.isCancelled());
                        gate.release.countDown();
                        var handle = rpc.get(5, TimeUnit.SECONDS);
                        try { awaitResponses(baseline); }
                        finally { NativeBridge.discardNativeResponse(handle.nativeId()); }
                        assertEquals(before + 1, customer.calls.get(), "Cancelled HTTP owner must not replay RPC");
                        assertNull(customer.last.get().value());
                        assertEquals(withLong ? Long.MIN_VALUE : 0, customer.last.get().id());
                        assertTrue(reply.isCancelled());
                    } finally {
                        gate.release.countDown();
                        rpc.whenComplete((handle, failure) -> { if (handle != null) NativeBridge.discardNativeResponse(handle.nativeId()); });
                    }
                }
                assertEquals(9, catalogs.get()); assertEquals(12, customer.calls.get());
                awaitResponses(baseline);
            } finally { NativeDubboBridge.closeClient(client); }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (provider.activeCodecContexts() != 0 && System.nanoTime() < deadline) Thread.sleep(5);
            assertEquals(0, provider.activeCodecContexts());
        }
        awaitResponses(baseline);
        System.out.println("P05_INTEROP_PASS transport=" + transport + " requests=21 handles=15 responseRegistry=0 providerContexts=0");
    }

    private static CompletableFuture<NativeResponseHandle> invoke(int client, boolean withLong, byte[] value) {
        return withLong ? NativeDubboBridge.invokeLongByteArrayArgsNativeJsonAsync(client,
                CustomerCommandService.class.getName(), CustomerDefinition__NativeProvider.CONTRACT.group(),
                CustomerDefinition__NativeProvider.CONTRACT.version(), "patchCustomerSegment", Long.MIN_VALUE, value, 3000)
                : NativeDubboBridge.invokeByteArrayArgNativeJsonAsync(client,
                CustomerCommandService.class.getName(), CustomerDefinition__NativeProvider.CONTRACT.group(),
                CustomerDefinition__NativeProvider.CONTRACT.version(), "createCustomer", value, 3000);
    }

    private static void assertHandleReleased(CompletableFuture<NativeResponseHandle> rpc, int baseline) throws Exception {
        NativeResponseHandle handle;
        try { handle = rpc.get(5, TimeUnit.SECONDS); }
        catch (Exception | Error failure) {
            rpc.whenComplete((late, error) -> { if (late != null) NativeBridge.discardNativeResponse(late.nativeId()); });
            throw failure;
        }
        try {
            assertEquals(200, handle.statusCode());
            assertEquals("application/json; charset=utf-8", handle.contentType());
            assertEquals(baseline + 1, registeredResponses());
            try (var body = DubboResponses.body(handle)) {
                assertEquals(handle.nativeId(), body.getNativeId());
                assertEquals(0, body.getBody().length, "Native result must not materialize a Java response byte array");
                assertEquals(baseline + 1, registeredResponses());
                body.close(); awaitResponses(baseline);
                body.close(); assertEquals(baseline, registeredResponses());
            }
        } finally { NativeBridge.discardNativeResponse(handle.nativeId()); }
    }

    private static int registeredResponses() {
        var match = RESPONSES.matcher(NativeBridge.nativeMemoryDiagnosticsJson());
        assertTrue(match.find(), "Actual native response registry diagnostics required");
        return Integer.parseInt(match.group(1));
    }

    private static void awaitResponses(int expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (registeredResponses() != expected && System.nanoTime() < deadline) Thread.sleep(5);
        assertEquals(expected, registeredResponses(), "Native response handle retained");
    }

    private static Path library(String pathProperty, String hashProperty) throws Exception {
        String value = System.getProperty(pathProperty), expected = System.getProperty(hashProperty);
        assertNotNull(value, "Explicit native library required: " + pathProperty);
        assertNotNull(expected, "Explicit native SHA256 required: " + hashProperty);
        assertTrue(expected.matches("[0-9a-f]{64}"), hashProperty);
        Path path = Path.of(value).toAbsolutePath().normalize();
        assertTrue(Files.isRegularFile(path), path.toString());
        var hash = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] block = new byte[8192];
            for (int count; (count = input.read(block)) != -1;) hash.update(block, 0, count);
        }
        assertEquals(expected, HexFormat.of().formatHex(hash.digest()), path.toString());
        return path;
    }

    private record Invocation(String method, long id, byte[] value) {}
    private static final class Gate {
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
    }
    private static final class Customer implements CustomerCommandService {
        final AtomicInteger calls = new AtomicInteger();
        final AtomicReference<Invocation> last = new AtomicReference<>();
        final AtomicReference<Gate> gate = new AtomicReference<>();
        final AtomicReference<byte[]> result = new AtomicReference<>(JSON);
        private byte[] respond(String method, long id, byte[] value) {
            last.set(new Invocation(method, id, value)); calls.incrementAndGet();
            Gate waiting = gate.getAndSet(null);
            if (waiting != null) {
                waiting.entered.countDown();
                try { assertTrue(waiting.release.await(5, TimeUnit.SECONDS), "Provider callback release deadline"); }
                catch (InterruptedException failure) { Thread.currentThread().interrupt(); throw new IllegalStateException(failure); }
            }
            return result.get();
        }
        public byte[] createCustomer(byte[] value) { return respond("createCustomer", 0, value); }
        public byte[] patchCustomerSegment(long id, byte[] value) { return respond("patchCustomerSegment", id, value); }
        public byte[] patchCustomerStatus(long id, byte[] value) { throw new AssertionError("Unexpected method"); }
        public byte[] deleteCustomer(long id, byte[] value) { throw new AssertionError("Unexpected method"); }
        public CustomerMutationResult createCustomerTyped(CreateCustomerCommand command) { throw new AssertionError("Unexpected method"); }
        public CustomerMutationResult patchCustomerStatusTyped(long id, String status, String request) { throw new AssertionError("Unexpected method"); }
    }
}
