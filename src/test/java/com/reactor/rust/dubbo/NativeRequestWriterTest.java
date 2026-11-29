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
}
