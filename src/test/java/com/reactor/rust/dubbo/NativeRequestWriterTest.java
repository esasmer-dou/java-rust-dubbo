package com.reactor.rust.dubbo;

import org.junit.jupiter.api.Test;
import java.nio.ByteBuffer;
import java.util.Collections;
import static org.junit.jupiter.api.Assertions.*;

class NativeRequestWriterTest {
    @Test void scalarsAndNullableValuesKeepExactBits() {
        try (var writer = NativeRequestWriter.borrow()) {
            writer.value(7); writer.value(-8L); writer.value(true); writer.value(-0.0);
            writer.value((String) null); writer.value("\u0130\ud83c\udf0d");
            var input = ByteBuffer.wrap(writer.bytes(), 0, writer.length());
            assertEquals(1, input.get()); assertEquals(7, input.getInt());
            assertEquals(1, input.get()); assertEquals(-8L, input.getLong());
            assertEquals(1, input.get()); assertEquals(1, input.get());
            assertEquals(1, input.get()); assertEquals(Double.doubleToRawLongBits(-0.0), input.getLong());
            assertEquals(0, input.get()); assertEquals(1, input.get());
            assertEquals(3, input.getInt()); assertEquals('\u0130', input.getChar());
            assertEquals('\ud83c', input.getChar()); assertEquals('\udf0d', input.getChar());
            assertFalse(input.hasRemaining());
        }
    }
    @Test void closeClearsLiveRangeAndRejectsReuse() {
        var writer = NativeRequestWriter.borrow(); writer.value("secret");
        byte[] bytes = writer.bytes(); int length = writer.length(); writer.close(); writer.close();
        for (int i = 0; i < length; i++) assertEquals(0, bytes[i]);
        assertThrows(IllegalStateException.class, writer::bytes);
        assertThrows(IllegalStateException.class, () -> writer.value(1));
    }
    @Test void listAndTraversalBudgetsAreBounded() {
        try (var writer = NativeRequestWriter.borrow()) {
            assertFalse(writer.list(null)); assertTrue(writer.list(Collections.emptyList()));
            assertThrows(IllegalArgumentException.class, () -> writer.list(Collections.nCopies(4097, 1)));
        }
        try (var writer = NativeRequestWriter.borrow()) {
            for (int i = 0; i < 65536; i++) writer.present(null);
            assertThrows(IllegalArgumentException.class, () -> writer.present(null));
        }
    }
    @Test void concurrentBorrowAndReleaseAcrossSixteenLeasesIsolatesBuffers() throws Exception {
        int threads = 16;
        var barrier = new java.util.concurrent.CyclicBarrier(threads);
        var errors = new java.util.concurrent.ConcurrentLinkedQueue<Throwable>();
        var workers = new Thread[threads];
        for (int t = 0; t < threads; t++) {
            int id = t;
            workers[t] = new Thread(() -> {
                try {
                    barrier.await();
                    for (int iter = 0; iter < 50; iter++) {
                        try (var writer = NativeRequestWriter.borrow()) {
                            writer.value(id);
                            writer.value((long) id * 1000L + iter);
                            writer.value("payload-" + id + "-" + iter);
                            var buf = ByteBuffer.wrap(writer.bytes(), 0, writer.length());
                            assertEquals(1, buf.get());
                            assertEquals(id, buf.getInt());
                            assertEquals(1, buf.get());
                            assertEquals((long) id * 1000L + iter, buf.getLong());
                            assertEquals(1, buf.get());
                            String expected = "payload-" + id + "-" + iter;
                            assertEquals(expected.length(), buf.getInt());
                            for (int c = 0; c < expected.length(); c++) {
                                assertEquals(expected.charAt(c), buf.getChar());
                            }
                            assertFalse(buf.hasRemaining());
                        }
                    }
                } catch (Throwable failure) {
                    errors.add(failure);
                }
            });
            workers[t].start();
        }
        for (Thread worker : workers) worker.join();
        assertTrue(errors.isEmpty(), () -> "Unexpected errors: " + errors);
    }
}
