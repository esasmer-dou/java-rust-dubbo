package com.reactor.rust.dubbo.provider;

import com.alibaba.com.caucho.hessian.io.SerializerFactory;
import com.reactor.rust.dubbo.runtime.Hessian2Input;
import com.reactor.rust.dubbo.runtime.Hessian2Output;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** Independent Apache Hessian peer; the production artifact does not depend on Hessian Lite. */
@GenerateNativeProvider(service = HessianCompatibilityTest.WireService.class)
public class HessianCompatibilityTest {
    public interface WireService {
        char character(char value);
        Character boxedCharacter(Character value);
        String text(String value);
        byte[] binary(byte[] value);
    }

    private static final NativeServiceContract<WireService> WIRE = HessianCompatibilityTest__NativeProvider.CONTRACT;
    private static final NativeServiceContract<NativeFixtures.ProbeService> PROBE = ProbeDefinition__NativeProvider.CONTRACT;
    private static final int SENTINEL = 47;

    @Test void apacheCharactersDecodeWithGeneratedCodec() throws Exception {
        for (char value : new char[]{0, 'a', '\u0130', '\u07ff', '\u0800', '\ud800', '\udfff', '\uffff'}) {
            assertEquals(value, generatedRead(WIRE, "character", apacheWrite(value)));
        }
    }

    @Test void generatedCharactersDecodeWithApacheCodec() throws Exception {
        for (char value : new char[]{0, 'a', '\u0130', '\u07ff', '\u0800', '\ud800', '\udfff', '\uffff'}) {
            assertEquals(value, apacheRead(generatedWrite(WIRE, "character", value), char.class));
        }
    }

    @Test void apacheBoxedCharactersAndNullDecodeWithGeneratedCodec() throws Exception {
        for (Character value : new Character[]{null, '\u0000', '\u011f', '\uffff'}) {
            assertEquals(value, generatedRead(WIRE, "boxedCharacter", apacheWrite(value)));
        }
    }

    @Test void generatedBoxedCharactersAndNullDecodeWithApacheCodec() throws Exception {
        for (Character value : new Character[]{null, '\u0000', '\u011f', '\uffff'}) {
            assertEquals(value, apacheRead(generatedWrite(WIRE, "boxedCharacter", value), Character.class));
        }
    }

    @Test void legacyGeneratedIntegerCharactersRemainReadable() throws Exception {
        for (String method : new String[]{"character", "boxedCharacter"}) {
            for (char value : new char[]{0, 'a', '\u0130', '\uffff'}) {
                assertEquals(value, generatedRead(WIRE, method, apacheWrite((int) value)));
            }
        }
    }

    @Test void apacheScalarRecordDecodesWithGeneratedCodec() throws Exception {
        var value = scalars();
        assertEquals(value, generatedRead(PROBE, "scalars", apacheWrite(value)));
    }

    @Test void generatedScalarRecordDecodesWithApacheCodec() throws Exception {
        var value = scalars();
        assertEquals(value, apacheRead(generatedWrite(PROBE, "scalars", value), NativeFixtures.Scalars.class));
    }

    @Test void apacheNestedRecordsCollectionsEnumsDecodeWithGeneratedCodec() throws Exception {
        var value = page();
        assertEquals(value, generatedRead(PROBE, "echo", apacheWrite(value)));
    }

    @Test void generatedNestedRecordsCollectionsEnumsDecodeWithApacheCodec() throws Exception {
        var value = page();
        assertEquals(value, apacheRead(generatedWrite(PROBE, "echo", value), NativeFixtures.Page.class));
    }

    @Test void apacheNullRecordAndNullableFieldsDecodeWithGeneratedCodec() throws Exception {
        for (var value : new NativeFixtures.Page[]{null, new NativeFixtures.Page(null, null, (byte)0, 'x', 0)}) {
            assertEquals(value, generatedRead(PROBE, "echo", apacheWrite(value)));
        }
    }

    @Test void generatedNullRecordAndNullableFieldsDecodeWithApacheCodec() throws Exception {
        for (var value : new NativeFixtures.Page[]{null, new NativeFixtures.Page(null, null, (byte)0, 'x', 0)}) {
            assertEquals(value, apacheRead(generatedWrite(PROBE, "echo", value), NativeFixtures.Page.class));
        }
    }

    @Test void apacheUnicodeStringChunksDecodeWithGeneratedCodec() throws Exception {
        for (String value : new String[]{null, "", "a".repeat(65534) + "\ud83d\ude80\u0130\u015f\u011f"}) {
            assertEquals(value, generatedRead(WIRE, "text", apacheWrite(value)));
        }
    }

    @Test void generatedUnicodeStringChunksDecodeWithApacheCodec() throws Exception {
        for (String value : new String[]{null, "", "a".repeat(65534) + "\ud83d\ude80\u0130\u015f\u011f"}) {
            assertEquals(value, apacheRead(generatedWrite(WIRE, "text", value), String.class));
        }
    }

    @Test void apacheBinaryChunksDecodeWithGeneratedCodec() throws Exception {
        for (byte[] value : binaries()) {
            assertArrayEquals(value, (byte[])generatedRead(WIRE, "binary", apacheWrite(value)));
        }
    }

    @Test void generatedBinaryChunksDecodeWithApacheCodec() throws Exception {
        for (byte[] value : binaries()) {
            assertArrayEquals(value, (byte[])apacheRead(generatedWrite(WIRE, "binary", value), byte[].class));
        }
    }

    private static NativeFixtures.Scalars scalars() {
        return new NativeFixtures.Scalars(true, Byte.MIN_VALUE, Short.MIN_VALUE, '\uffff', Integer.MIN_VALUE,
                Long.MIN_VALUE, Float.NEGATIVE_INFINITY, Double.NaN, false, Byte.MAX_VALUE, Short.MAX_VALUE,
                '\u0000', Integer.MAX_VALUE, Long.MAX_VALUE, Float.POSITIVE_INFINITY, Double.MAX_VALUE);
    }

    private static NativeFixtures.Page page() {
        return new NativeFixtures.Page(Arrays.asList(new NativeFixtures.Row("\u0130pek \ud83d\ude80", 7L, NativeFixtures.State.ACTIVE),
                null, new NativeFixtures.Row("\u00c7a\u011fr\u0131", null, NativeFixtures.State.NEW)),
                Map.of("\u015f", 7, "zero", 0), (byte)-128, '\u0130', 1.234);
    }

    private static List<byte[]> binaries() {
        byte[] large = new byte[65537];
        for (int i = 0; i < large.length; i++) large[i] = (byte)i;
        return Arrays.asList(null, new byte[0], new byte[]{0, -1, 7}, large);
    }

    private static byte[] apacheWrite(Object value) throws Exception {
        var bytes = new ByteArrayOutputStream();
        var out = new com.alibaba.com.caucho.hessian.io.Hessian2Output(bytes);
        out.setSerializerFactory(factory());
        out.writeObject(value);
        out.writeInt(SENTINEL);
        out.flush();
        return bytes.toByteArray();
    }

    private static Object apacheRead(byte[] bytes, Class<?> type) throws Exception {
        var in = new com.alibaba.com.caucho.hessian.io.Hessian2Input(new ByteArrayInputStream(bytes));
        in.setSerializerFactory(factory());
        Object value = in.readObject(type);
        assertEquals(SENTINEL, in.readInt(), "Codec consumed beyond the value boundary");
        return value;
    }

    private static SerializerFactory factory() {
        var factory = new SerializerFactory(HessianCompatibilityTest.class.getClassLoader());
        factory.setAllowNonSerializable(true);
        return factory;
    }

    private static Object generatedRead(NativeServiceContract<?> contract, String method, byte[] bytes) {
        var in = new Hessian2Input();
        ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.length).put(bytes);
        try {
            in.attach(buffer, bytes.length, 4096);
            Object value = contract.readArguments(method(contract, method), in)[0];
            assertEquals(SENTINEL, in.readInt(), "Codec consumed beyond the value boundary");
            assertEquals(0, in.remaining());
            return value;
        } finally { in.detach(); }
    }

    private static byte[] generatedWrite(NativeServiceContract<?> contract, String method, Object value) {
        var out = new Hessian2Output();
        try {
            out.attach(ByteBuffer.allocateDirect(262144), 0);
            contract.writeResult(method(contract, method), out, value);
            out.writeInt(SENTINEL);
            byte[] bytes = new byte[out.position()];
            out.buffer().duplicate().position(0).get(bytes);
            return bytes;
        } finally { out.detach(); }
    }

    private static int method(NativeServiceContract<?> contract, String name) {
        return contract.methods().stream().filter(method -> method.name().equals(name)).findFirst().orElseThrow().id();
    }
}
