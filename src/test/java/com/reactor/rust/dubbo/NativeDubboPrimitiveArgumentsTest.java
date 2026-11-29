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
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "reactor.test.native-dubbo", matches = "true")
@Isolated("Native configuration and response registry are process-global")
class NativeDubboPrimitiveArgumentsTest {
    private static final Pattern RESPONSES = Pattern.compile("\"static_responses\":\\{\"count\":(\\d+)");

    interface Service {
        byte[] count(int value);
        byte[] number(long value);
        byte[] enabled(boolean value);
    }

    @Test
    void exactPrimitiveValuesAndAttachmentsReachHessianProvider() throws Exception {
        int baseline = responseCount();
        for (int kind = 1; kind <= 3; kind++) {
            long[] values = switch (kind) {
                case 1 -> new long[]{Integer.MIN_VALUE, -1, 0, Integer.MAX_VALUE};
                case 2 -> new long[]{Long.MIN_VALUE, -1, 0, Long.MAX_VALUE};
                default -> new long[]{0, 1};
            };
            for (long value : values) {
                try (var provider = new Provider(kind, value, 1, false)) {
                    int client = createClient(provider);
                    try {
                        var handle = invoke(client, kind, value).get(5, TimeUnit.SECONDS);
                        try {
                            provider.result.get(5, TimeUnit.SECONDS);
                            assertEquals(baseline + 1, responseCount());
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
    }

    @Test
    void nullProviderResponseKeepsExistingEmptyBodyOwnershipContract() throws Exception {
        int baseline = responseCount();
        try (var provider = new Provider(2, 42, 2, false)) {
            int client = createClient(provider);
            try {
                var handle = invoke(client, 2, 42).get(5, TimeUnit.SECONDS);
                try {
                    provider.result.get(5, TimeUnit.SECONDS);
                    assertEquals(baseline + 1, responseCount());
                } finally {
                    NativeBridge.discardNativeResponse(handle.nativeId());
                }
                awaitResponses(baseline);
            } finally {
                NativeDubboBridge.closeClient(client);
            }
        }
    }

    @Test
    void providerExceptionFailsWithoutRetainingHandle() throws Exception {
        int baseline = responseCount();
        try (var provider = new Provider(2, 42, 0, false)) {
            int client = createClient(provider);
            try {
                var failure = assertThrows(java.util.concurrent.ExecutionException.class,
                        () -> invoke(client, 2, 42).get(5, TimeUnit.SECONDS));
                assertTrue(failure.getCause().getMessage().contains("Hessian exception"));
                provider.result.get(5, TimeUnit.SECONDS);
                awaitResponses(baseline);
            } finally {
                NativeDubboBridge.closeClient(client);
            }
        }
    }

    @Test
    void cancelledRestReplyReleasesLatePrimitiveResponse() throws Exception {
        int baseline = responseCount();
        try (var provider = new Provider(3, 1, 1, true)) {
            int client = createClient(provider);
            try {
                var rpc = invoke(client, 3, 1);
                var reply = DubboResponses.replyAsync(rpc, DubboResponses::ok);
                try {
                    assertTrue(provider.read.await(5, TimeUnit.SECONDS));
                    assertTrue(reply.cancel(false));
                    provider.respond.countDown();
                    var handle = rpc.get(5, TimeUnit.SECONDS);
                    try {
                        provider.result.get(5, TimeUnit.SECONDS);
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

    private static CompletableFuture<NativeResponseHandle> invoke(int client, int kind, long value) throws Exception {
        Class<?> type = kind == 1 ? int.class : kind == 2 ? long.class : boolean.class;
        String method = kind == 1 ? "count" : kind == 2 ? "number" : "enabled";
        var spec = DubboReferenceSpec.builder(Service.class).group("rd04-group").version("2.1.0").timeoutMs(5000).build();
        var invoker = new NativeDubboMethodInvoker<>(client, DubboConsumerConfig.fromProperties(new Properties()),
                spec, Service.class.getMethod(method, type), byte[].class);
        return switch (kind) {
            case 1 -> invoker.invokeNativeJsonResponseAsync((int) value);
            case 2 -> invoker.invokeNativeJsonResponseAsync(value);
            default -> invoker.invokeNativeJsonResponseAsync(value != 0);
        };
    }

    private static int createClient(Provider provider) {
        String transport = System.getProperty("reactor.test.dubbo.transport");
        assertTrue("blocking".equals(transport) || "tokio-demux".equals(transport));
        NativeDubboBridge.configureAsync(2, 16, transport);
        int client = NativeDubboBridge.createClient(5000, 16, 1024, 1);
        try {
            NativeDubboBridge.updateProviders(client, "127.0.0.1:" + provider.server.getLocalPort());
            return client;
        } catch (RuntimeException | Error failure) {
            NativeDubboBridge.closeClient(client);
            throw failure;
        }
    }

    private static int responseCount() {
        var match = RESPONSES.matcher(NativeBridge.nativeMemoryDiagnosticsJson());
        assertTrue(match.find());
        return Integer.parseInt(match.group(1));
    }

    private static void awaitResponses(int expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (responseCount() != expected && System.nanoTime() < deadline) Thread.sleep(5);
        assertEquals(expected, responseCount(), "Native response handle retained");
    }

    private static final class Provider implements AutoCloseable {
        final ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
        final java.util.concurrent.ExecutorService worker = Executors.newSingleThreadExecutor();
        final CountDownLatch read = new CountDownLatch(1);
        final CountDownLatch respond = new CountDownLatch(1);
        final java.util.concurrent.Future<?> result;
        volatile Socket peer;

        Provider(int kind, long expected, int responseFlag, boolean delayed) throws Exception {
            server.setSoTimeout(5000);
            result = worker.submit(() -> {
                try (Socket socket = server.accept()) {
                    peer = socket;
                    socket.setSoTimeout(5000);
                    var input = new DataInputStream(socket.getInputStream());
                    byte[] header = new byte[16];
                    input.readFully(header);
                    assertEquals(0xdabb, ByteBuffer.wrap(header).getShort() & 0xffff);
                    assertEquals(0xc2, header[2] & 255);
                    int length = ByteBuffer.wrap(header, 12, 4).getInt();
                    assertTrue(length > 0 && length < 8192);
                    byte[] body = new byte[length];
                    input.readFully(body);
                    var hessian = new Hessian2Input(new ByteArrayInputStream(body));
                    assertEquals("2.0.2", hessian.readString());
                    assertEquals(Service.class.getName(), hessian.readString());
                    assertEquals("2.1.0", hessian.readString());
                    assertEquals(kind == 1 ? "count" : kind == 2 ? "number" : "enabled", hessian.readString());
                    assertEquals(kind == 1 ? "I" : kind == 2 ? "J" : "Z", hessian.readString());
                    if (kind == 1) assertEquals((int) expected, hessian.readInt());
                    else if (kind == 2) assertEquals(expected, hessian.readLong());
                    else assertEquals(expected != 0, hessian.readBoolean());
                    var attachments = (Map<?, ?>) hessian.readObject(Map.class);
                    assertEquals(Service.class.getName(), attachments.get("path"));
                    assertEquals("rd04-group", attachments.get("group"));
                    assertEquals("2.1.0", attachments.get("version"));
                    assertEquals("5000", attachments.get("timeout"));
                    assertEquals(-1, hessian.read());
                    read.countDown();
                    if (delayed) assertTrue(respond.await(5, TimeUnit.SECONDS));
                    byte[] response = switch (responseFlag) {
                        case 0 -> new byte[]{(byte) 0x90, 'N'};
                        case 2 -> new byte[]{(byte) 0x92};
                        default -> new byte[]{(byte) 0x91, 0x22, '{', '}'};
                    };
                    header[2] = 2;
                    header[3] = 20;
                    ByteBuffer.wrap(header, 12, 4).putInt(response.length);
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
