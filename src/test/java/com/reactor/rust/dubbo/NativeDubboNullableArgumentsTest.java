package com.reactor.rust.dubbo;

import com.alibaba.com.caucho.hessian.io.Hessian2Input;
import com.reactor.rust.bridge.NativeBridge;
import com.reactor.rust.dubbo.http.DubboResponses;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "reactor.test.native-dubbo", matches = "true")
@Isolated("Native Dubbo configuration and response diagnostics are process-global")
class NativeDubboNullableArgumentsTest {
    private static final Pattern RESPONSES = Pattern.compile("\"static_responses\":\\{\"count\":(\\d+)");

    interface Service {
        byte[] one(byte[] value);
        byte[] two(long number, byte[] value);
    }

    @Test
    void oneByteArrayArgumentReachesWireWithoutNullCoercionAndReleasesHandles() throws Exception {
        checkArguments(false);
    }

    @Test
    void longAndByteArrayArgumentsReachWireWithoutNullCoercionAndReleaseHandles() throws Exception {
        checkArguments(true);
    }

    private void checkArguments(boolean withLong) throws Exception {
        int baseline = registeredResponses();
        for (byte[] value : new byte[][]{null, new byte[0], new byte[]{0, -1, 7}, null}) {
            try (var provider = new Provider(withLong, value)) {
                int client = createClient(provider);
                try {
                    var handle = invoke(client, withLong, value).get(5, TimeUnit.SECONDS);
                    try {
                        provider.result.get(5, TimeUnit.SECONDS);
                        assertEquals(baseline + 1, registeredResponses());
                        var body = DubboResponses.ok(handle).getBody();
                        assertEquals(handle.nativeId(), body.getNativeId());
                        body.close();
                        body.close();
                    } finally {
                        NativeBridge.discardNativeResponse(handle.nativeId());
                    }
                    awaitResponses(baseline);
                } finally {
                    NativeDubboBridge.closeClient(client);
                }
            }
        }
    }

    @Test
    void invalidMetadataRejectsBothShapesWithoutRegisteringResponseHandles() {
        assertEquals(29, NativeBridge.nativeAbiVersion());
        String buildInfo = NativeBridge.nativeBuildInfo();
        assertTrue(buildInfo.contains("\nrestAbi=29\n"));
        assertTrue(buildInfo.contains("\ndubboAbi=7\n"));
        assertTrue(buildInfo.contains("\nredisAbi=6\n"));
        assertTrue(buildInfo.contains("\nglowrootAbi=6\n"));
        System.out.println("P05_NATIVE_BUILD_INFO\n" + buildInfo);
        int baseline = registeredResponses();
        configure();
        int client = NativeDubboBridge.createClient(5000, 16, 1024, 1);
        try {
            assertThrows(CompletionException.class, () -> NativeDubboBridge.invokeByteArrayArgNativeJsonAsync(
                    client, null, null, null, "one", null, 5000).join());
            assertThrows(CompletionException.class, () -> NativeDubboBridge.invokeLongByteArrayArgsNativeJsonAsync(
                    client, Service.class.getName(), null, null, " ", Long.MIN_VALUE, null, 5000).join());
            assertEquals(baseline, registeredResponses());
        } finally {
            NativeDubboBridge.closeClient(client);
        }
    }

    @Test
    void cancelledReplyDiscardsLateNullArgumentResponseInBothShapes() throws Exception {
        int baseline = registeredResponses();
        for (boolean withLong : new boolean[]{false, true}) {
            try (var provider = new Provider(withLong, null)) {
                provider.delay = true;
                int client = createClient(provider);
                try {
                    var rpc = invoke(client, withLong, null);
                    var reply = DubboResponses.replyAsync(rpc, DubboResponses::ok);
                    try {
                        assertTrue(provider.requestRead.await(5, TimeUnit.SECONDS));
                        assertTrue(reply.cancel(false));
                        provider.respond.countDown();
                        var handle = rpc.get(5, TimeUnit.SECONDS);
                        try {
                            provider.result.get(5, TimeUnit.SECONDS);
                            assertTrue(reply.isCancelled());
                            assertFalse(rpc.isCancelled());
                            awaitResponses(baseline);
                        } finally {
                            NativeBridge.discardNativeResponse(handle.nativeId());
                        }
                    } finally {
                        provider.respond.countDown();
                        rpc.whenComplete((handle, failure) -> {
                            if (handle != null) NativeBridge.discardNativeResponse(handle.nativeId());
                        });
                    }
                } finally {
                    NativeDubboBridge.closeClient(client);
                }
            }
        }
    }

    private static CompletableFuture<NativeResponseHandle> invoke(int client, boolean withLong, byte[] value) throws Exception {
        var config = DubboConsumerConfig.fromProperties(new Properties());
        var method = withLong ? Service.class.getMethod("two", long.class, byte[].class)
                : Service.class.getMethod("one", byte[].class);
        var invoker = new NativeDubboMethodInvoker<>(client, config, DubboReferenceSpec.of(Service.class), method, byte[].class);
        return withLong ? invoker.invokeNativeJsonResponseAsync(Long.MIN_VALUE, value)
                : invoker.invokeNativeJsonResponseAsync(value);
    }

    private static void configure() {
        String transport = System.getProperty("reactor.test.dubbo.transport");
        assertTrue("blocking".equals(transport) || "tokio-demux".equals(transport), "Explicit transport required");
        NativeDubboBridge.configureAsync(2, 16, transport);
    }

    private static int createClient(Provider provider) {
        configure();
        int client = NativeDubboBridge.createClient(5000, 16, 1024, 1);
        try {
            NativeDubboBridge.updateProviders(client, "127.0.0.1:" + provider.server.getLocalPort());
            return client;
        } catch (RuntimeException | Error failure) {
            NativeDubboBridge.closeClient(client);
            throw failure;
        }
    }

    private static int registeredResponses() {
        var match = RESPONSES.matcher(NativeBridge.nativeMemoryDiagnosticsJson());
        assertTrue(match.find(), "Response registry diagnostics required");
        return Integer.parseInt(match.group(1));
    }

    private static void awaitResponses(int expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (registeredResponses() != expected && System.nanoTime() < deadline) Thread.sleep(5);
        assertEquals(expected, registeredResponses(), "Native response handle retained");
    }

    private static final class Provider implements AutoCloseable {
        final ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
        final ExecutorService worker = Executors.newSingleThreadExecutor();
        final CountDownLatch requestRead = new CountDownLatch(1);
        final CountDownLatch respond = new CountDownLatch(1);
        final Future<?> result;
        volatile Socket peer;
        volatile boolean delay;

        Provider(boolean withLong, byte[] expected) throws Exception {
            server.setSoTimeout(5000);
            result = worker.submit(() -> {
                try (Socket socket = server.accept()) {
                    peer = socket;
                    socket.setSoTimeout(5000);
                    var input = new DataInputStream(socket.getInputStream());
                    byte[] header = new byte[16];
                    input.readFully(header);
                    assertEquals(0xda, header[0] & 255);
                    assertEquals(0xbb, header[1] & 255);
                    assertEquals(0xc2, header[2] & 255);
                    int size = java.nio.ByteBuffer.wrap(header, 12, 4).getInt();
                    assertTrue(size > 0 && size < 8192);
                    byte[] body = new byte[size];
                    input.readFully(body);
                    var hessian = new Hessian2Input(new ByteArrayInputStream(body));
                    assertEquals("2.0.2", hessian.readString());
                    assertEquals(Service.class.getName(), hessian.readString());
                    assertEquals("0.0.0", hessian.readString());
                    assertEquals(withLong ? "two" : "one", hessian.readString());
                    assertEquals(withLong ? "J[B" : "[B", hessian.readString());
                    if (withLong) assertEquals(Long.MIN_VALUE, hessian.readLong());
                    if (expected == null) assertNull(hessian.readBytes());
                    else assertArrayEquals(expected, hessian.readBytes());
                    assertEquals(Service.class.getName(), ((Map<?, ?>) hessian.readObject(Map.class)).get("path"));
                    assertEquals(-1, hessian.read());
                    requestRead.countDown();
                    if (delay) assertTrue(respond.await(5, TimeUnit.SECONDS));
                    byte[] response = {(byte) 0x91, 0x22, '{', '}'};
                    header[2] = 2;
                    header[3] = 20;
                    java.nio.ByteBuffer.wrap(header, 12, 4).putInt(response.length);
                    var output = new DataOutputStream(socket.getOutputStream());
                    output.write(header);
                    output.write(response);
                    output.flush();
                } catch (Exception failure) {
                    throw new RuntimeException(failure);
                }
            });
        }

        @Override
        public void close() throws Exception {
            respond.countDown();
            server.close();
            if (peer != null) peer.close();
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(6, TimeUnit.SECONDS));
            result.get(1, TimeUnit.SECONDS);
        }
    }
}
