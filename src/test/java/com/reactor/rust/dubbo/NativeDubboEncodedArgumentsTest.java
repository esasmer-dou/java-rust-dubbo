package com.reactor.rust.dubbo;

import com.alibaba.com.caucho.hessian.io.Hessian2Input;
import com.alibaba.com.caucho.hessian.io.Hessian2Output;
import com.reactor.rust.bridge.NativeBridge;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.parallel.Isolated;
import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "reactor.test.native-dubbo", matches = "true")
@Isolated("Native client transport is process global")
class NativeDubboEncodedArgumentsTest {
    public static class Item implements Serializable {
        public int id; public String name;
    }
    interface Service { byte[] save(List<Item> items, String note); }
    static final String ITEM = "{\"record\":\"" + Item.class.getName()
            + "\",\"fields\":[[\"id\",\"int\"],[\"name\",\"string\"]]}";
    static final String INPUT = "{\"record\":\"arguments\",\"fields\":[[\"items\",{\"list\":"
            + ITEM + "}],[\"note\",\"string\"]]}";

    @Test void officialDecoderReadsRepeatedRecordTypesNullAndUnicode() throws Exception {
        exchange(false, false);
    }
    @Test void officialDecoderReadsChunkedUnicodeAndNativeTypedResponse() throws Exception {
        exchange(true, true);
    }
    @Test void malformedInputDoesNotLeavePendingCallOrHandle() throws Exception {
        int client = client();
        try (var writer = NativeRequestWriter.borrow()) {
            var method = method(client);
            var future = method.invokeNativeEncodedJsonResponseAsync(INPUT, "", writer);
            assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
            assertEquals(0, NativeDubboBridge.pendingCountForTest());
        } finally { NativeDubboBridge.closeClient(client); }
    }
    @Test void requestPlansAreDeduplicatedBoundedAndClientOwned() throws Exception {
        int client = client();
        int schema = NativeDubboBridge.registerJsonSchema(client, INPUT);
        try {
            int first = NativeDubboBridge.registerRequestPlan(client, Service.class.getName(), null,
                    "0.0.0", "save", "Ljava/util/List;Ljava/lang/String;", 5000, schema, 0);
            assertEquals(first, NativeDubboBridge.registerRequestPlan(client, Service.class.getName(), null,
                    "0.0.0", "save", "Ljava/util/List;Ljava/lang/String;", 5000, schema, 0));
            for (int i = 1; i < 64; i++) NativeDubboBridge.registerRequestPlan(client, Service.class.getName(),
                    null, "0.0.0", "save" + i, "Ljava/util/List;Ljava/lang/String;", 5000, schema, 0);
            assertThrows(DubboConsumerException.class, () -> NativeDubboBridge.registerRequestPlan(client,
                    Service.class.getName(), null, "0.0.0", "overflow", "Ljava/util/List;", 5000, schema, 0));
            try (var writer = NativeRequestWriter.borrow()) {
                assertThrows(ExecutionException.class, () -> NativeDubboBridge.invokePreparedAsync(client,
                        65, writer, 5000).get(5, TimeUnit.SECONDS));
            }
        } finally { NativeDubboBridge.closeClient(client); }
        try (var writer = NativeRequestWriter.borrow()) {
            assertThrows(ExecutionException.class, () -> NativeDubboBridge.invokePreparedAsync(client,
                    1, writer, 5000).get(5, TimeUnit.SECONDS));
        }
        assertEquals(0, NativeDubboBridge.pendingCountForTest());
    }
    private static int client() {
        NativeDubboBridge.configureAsync(2, 16, System.getProperty("reactor.test.dubbo.transport"));
        return NativeDubboBridge.createClient(5000, 16, 262144, 1);
    }
    private static NativeDubboMethodInvoker<byte[]> method(int client) throws Exception {
        return new NativeDubboMethodInvoker<>(client, DubboConsumerConfig.fromProperties(new Properties()),
                DubboReferenceSpec.of(Service.class), Service.class.getMethod("save", List.class, String.class), byte[].class);
    }
    private static void exchange(boolean large, boolean typedResponse) throws Exception {
        String note = large ? "\u0130pek \ud83c\udf0d".repeat(5000) : "\u0130pek \u015eahin \ud83c\udf0d";
        try (var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             var executor = Executors.newSingleThreadExecutor()) {
            server.setSoTimeout(5000);
            var provider = executor.submit(() -> {
                try (var socket = server.accept()) {
                    socket.setSoTimeout(5000); var in = new DataInputStream(socket.getInputStream());
                    byte[] header = in.readNBytes(16); int length = ByteBuffer.wrap(header, 12, 4).getInt();
                    var input = new Hessian2Input(new ByteArrayInputStream(in.readNBytes(length)));
                    assertEquals("2.0.2", input.readString()); assertEquals(Service.class.getName(), input.readString());
                    input.readString(); assertEquals("save", input.readString());
                    assertEquals("Ljava/util/List;Ljava/lang/String;", input.readString());
                    var items = (List<?>) input.readObject(); assertEquals(3, items.size());
                    assertEquals(7, ((Item) items.get(0)).id); assertEquals(note, ((Item) items.get(0)).name);
                    assertNull(items.get(1)); assertEquals(9, ((Item) items.get(2)).id);
                    assertNull(((Item) items.get(2)).name); assertEquals(note, input.readString());
                    assertInstanceOf(Map.class, input.readObject()); assertEquals(-1, input.read());
                    var bytes = new ByteArrayOutputStream(); var output = new Hessian2Output(bytes);
                    output.writeInt(1); output.writeObject(typedResponse ? "ok" : "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    output.flush(); byte[] body = bytes.toByteArray(); header[2] = 2; header[3] = 20;
                    ByteBuffer.wrap(header, 12, 4).putInt(body.length);
                    socket.getOutputStream().write(header); socket.getOutputStream().write(body); socket.getOutputStream().flush();
                } catch (IOException e) { throw new UncheckedIOException(e); }
            });
            int client = client();
            try (var writer = NativeRequestWriter.borrow()) {
                NativeDubboBridge.updateProviders(client, "127.0.0.1:" + server.getLocalPort());
                writer.list(Arrays.asList(1, null, 2)); writer.present(1); writer.value(7); writer.value(note);
                writer.present(null); writer.present(1); writer.value(9); writer.value((String)null); writer.value(note);
                var handle = method(client).invokeNativeEncodedJsonResponseAsync(INPUT, typedResponse ? "\"string\"" : "", writer)
                        .get(5, TimeUnit.SECONDS);
                assertTrue(handle.nativeId() > 0); NativeBridge.discardNativeResponse(handle.nativeId());
                provider.get(5, TimeUnit.SECONDS); assertEquals(0, NativeDubboBridge.pendingCountForTest());
            } finally { NativeDubboBridge.closeClient(client); }
        }
    }
}
