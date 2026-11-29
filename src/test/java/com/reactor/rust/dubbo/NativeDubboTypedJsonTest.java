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
@Isolated("Native response ownership and transport are process global")
class NativeDubboTypedJsonTest {
    public record Item(int id, String name) implements Serializable {}
    interface Service { List<Item> items(int limit); }
    static final String SCHEMA = "{\"list\":{\"record\":\"" + Item.class.getName()
            + "\",\"fields\":[[\"id\",\"int\"],[\"name\",\"string\"]]}}";

    @Test void officialHessianRecordsListsUnicodeReferencesAndAttachments() throws Exception {
        var item = new Item(7, "İpek Şahin 🌍");
        exchange(List.of(item, item), SCHEMA, 65536, false, false);
    }
    @Test void nullAndEmptyLists() throws Exception {
        exchange(null, SCHEMA, 65536, false, false);
        exchange(List.of(), SCHEMA, 65536, false, false);
    }
    @Test void schemaMismatchFailsWithoutNativeHandle() throws Exception {
        exchange(List.of(new Item(7, "x")), "{\"list\":\"string\"}", 65536, true, false);
    }
    @Test void outputBudgetAndTrailingBytesAreRejected() throws Exception {
        // Repeated reference expands on the JSON wire; its expansion must remain budgeted.
        var item = new Item(7, "x".repeat(50));
        exchange(Collections.nCopies(50, item), SCHEMA, 512, true, false);
        exchange(List.of(new Item(7, "x")), SCHEMA, 65536, true, true);
    }
    @Test void registrationIsBoundedAndClientOwned() throws Exception {
        int client = client(65536);
        try {
            for (int i = 0; i < 64; i++) {
                String schema = "{\"record\":\"A" + i + "\",\"fields\":[]}";
                int id = NativeDubboBridge.registerJsonSchema(client, schema);
                assertEquals(i + 1, id);
                assertEquals(id, NativeDubboBridge.registerJsonSchema(client, schema));
            }
            assertThrows(DubboConsumerException.class, () -> NativeDubboBridge.registerJsonSchema(client,
                    "{\"record\":\"overflow\",\"fields\":[]}"));
        } finally { NativeDubboBridge.closeClient(client); }
        int fresh = client(65536);
        try { assertEquals(1, NativeDubboBridge.registerJsonSchema(fresh, SCHEMA)); }
        finally { NativeDubboBridge.closeClient(fresh); }
    }

    private static int client(int budget) {
        NativeDubboBridge.configureAsync(2, 16, System.getProperty("reactor.test.dubbo.transport"));
        return NativeDubboBridge.createClient(5000, 16, budget, 1);
    }

    private static void exchange(Object value, String schema, int budget, boolean fails, boolean trailing) throws Exception {
        try (var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             var executor = Executors.newSingleThreadExecutor()) {
            server.setSoTimeout(5000);
            var provider = executor.submit(() -> {
                try (var socket = server.accept()) {
                    socket.setSoTimeout(5000);
                    var in = new DataInputStream(socket.getInputStream());
                    byte[] header = in.readNBytes(16);
                    int length = ByteBuffer.wrap(header, 12, 4).getInt();
                    assertTrue(length > 0 && length < 4096);
                    var hessian = new Hessian2Input(new ByteArrayInputStream(in.readNBytes(length)));
                    assertEquals("2.0.2", hessian.readString());
                    assertEquals(Service.class.getName(), hessian.readString());
                    hessian.readString(); assertEquals("items", hessian.readString());
                    assertEquals("I", hessian.readString()); assertEquals(2, hessian.readInt());
                    assertInstanceOf(Map.class, hessian.readObject()); assertEquals(-1, hessian.read());
                    var bytes = new ByteArrayOutputStream(); var output = new Hessian2Output(bytes);
                    output.writeInt(value == null ? 5 : 4);
                    if (value != null) output.writeObject(value);
                    output.writeObject(Map.of("provider", "test")); output.flush();
                    if (trailing) bytes.write(0x90);
                    byte[] body = bytes.toByteArray();
                    header[2] = 2; header[3] = 20; ByteBuffer.wrap(header, 12, 4).putInt(body.length);
                    socket.getOutputStream().write(header); socket.getOutputStream().write(body);
                    socket.getOutputStream().flush();
                } catch (IOException e) { throw new UncheckedIOException(e); }
            });
            int client = client(budget);
            String before = NativeBridge.nativeMemoryDiagnosticsJson();
            try {
                NativeDubboBridge.updateProviders(client, "127.0.0.1:" + server.getLocalPort());
                var method = new NativeDubboMethodInvoker<>(client, DubboConsumerConfig.fromProperties(new Properties()),
                        DubboReferenceSpec.of(Service.class), Service.class.getMethod("items", int.class), List.class);
                var future = method.invokeNativeTypedJsonResponseAsync(schema, 2);
                if (fails) assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
                else {
                    var handle = future.get(5, TimeUnit.SECONDS);
                    assertTrue(handle.nativeId() > 0); NativeBridge.discardNativeResponse(handle.nativeId());
                }
                provider.get(5, TimeUnit.SECONDS);
                var count = java.util.regex.Pattern.compile("\"static_responses\":\\{\"count\":(\\d+)");
                var prior = count.matcher(before); var after = count.matcher(NativeBridge.nativeMemoryDiagnosticsJson());
                assertTrue(prior.find()); assertTrue(after.find()); assertEquals(prior.group(1), after.group(1));
            } finally { NativeDubboBridge.closeClient(client); }
        }
    }
}
