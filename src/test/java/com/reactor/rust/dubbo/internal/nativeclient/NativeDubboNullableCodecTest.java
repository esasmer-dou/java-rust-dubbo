package com.reactor.rust.dubbo.internal.nativeclient;

import com.alibaba.com.caucho.hessian.io.Hessian2Input;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class NativeDubboNullableCodecTest {
    @Test
    void oneByteArrayArgumentPreservesNullEmptyAndValue() throws Exception {
        check(false);
    }

    @Test
    void longAndByteArrayArgumentsPreserveNullEmptyAndValue() throws Exception {
        check(true);
    }

    private void check(boolean withLong) throws Exception {
        var plan = new NativeDubboCodec.MethodPlan("sample.NullableService", null, "0.0.0", "get",
                byte[].class, withLong ? new Class<?>[]{long.class, byte[].class} : new Class<?>[]{byte[].class},
                withLong ? "J[B" : "[B", getClass().getClassLoader());
        for (byte[] value : new byte[][]{null, new byte[0], new byte[]{0, -1, 7}, null}) {
            var wire = NativeDubboCodec.encodeRequest(plan,
                    withLong ? new Object[]{Long.MIN_VALUE, value} : new Object[]{value}, 800);
            var input = new Hessian2Input(new ByteArrayInputStream(wire));
            assertEquals("2.0.2", input.readString());
            assertEquals("sample.NullableService", input.readString());
            assertEquals("0.0.0", input.readString());
            assertEquals("get", input.readString());
            assertEquals(withLong ? "J[B" : "[B", input.readString());
            if (withLong) assertEquals(Long.MIN_VALUE, input.readLong());
            if (value == null) assertNull(input.readBytes());
            else assertArrayEquals(value, input.readBytes());
            assertEquals("800", ((Map<?, ?>) input.readObject(Map.class)).get("timeout"));
            assertEquals(-1, input.read());
        }
    }
}
