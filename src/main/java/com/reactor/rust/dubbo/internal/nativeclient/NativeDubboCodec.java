package com.reactor.rust.dubbo.internal.nativeclient;

import com.reactor.rust.dubbo.DubboConsumerException;

import com.alibaba.com.caucho.hessian.io.Hessian2Input;
import com.alibaba.com.caucho.hessian.io.Hessian2Output;
import com.alibaba.com.caucho.hessian.io.SerializerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.ref.WeakReference;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.WeakHashMap;
import java.util.concurrent.atomic.AtomicReferenceArray;

public final class NativeDubboCodec {

    private static final String DUBBO_PROTOCOL_VERSION = "2.0.2";
    private static final int RESPONSE_WITH_EXCEPTION = 0;
    private static final int RESPONSE_VALUE = 1;
    private static final int RESPONSE_NULL_VALUE = 2;
    private static final int RESPONSE_WITH_EXCEPTION_WITH_ATTACHMENTS = 3;
    private static final int RESPONSE_VALUE_WITH_ATTACHMENTS = 4;
    private static final int RESPONSE_NULL_VALUE_WITH_ATTACHMENTS = 5;
    private static final int REQUEST_BUFFER_INITIAL_BYTES = Integer.getInteger(
            "reactor.dubbo.hessian.request-buffer-initial-bytes",
            256
    );
    private static final int REQUEST_BUFFER_RETAIN_MAX_BYTES = Integer.getInteger(
            "reactor.dubbo.hessian.request-buffer-retain-max-bytes",
            4 * 1024
    );
    private static final int RESPONSE_CODEC_RETAIN_MAX_BYTES = Integer.getInteger(
            "reactor.dubbo.hessian.response-codec-retain-max-bytes",
            16 * 1024
    );
    private static final int REQUEST_CODEC_POOL_SIZE = powerOfTwoPoolSize(
            Integer.getInteger("reactor.dubbo.hessian.request-codec-pool-size", 16));
    private static final int RESPONSE_CODEC_POOL_SIZE = powerOfTwoPoolSize(
            Integer.getInteger("reactor.dubbo.hessian.response-codec-pool-size", 16));
    // Process-bounded pools (not ThreadLocals): arbitrary caller/virtual threads cannot grow retention.
    private static final AtomicReferenceArray<RequestCodec> REQUEST_CODECS =
            new AtomicReferenceArray<>(REQUEST_CODEC_POOL_SIZE);
    private static final int REQUEST_CODECS_MASK = REQUEST_CODEC_POOL_SIZE - 1;
    private static final AtomicReferenceArray<ResponseCodec> RESPONSE_CODECS =
            new AtomicReferenceArray<>(RESPONSE_CODEC_POOL_SIZE);
    private static final int RESPONSE_CODECS_MASK = RESPONSE_CODEC_POOL_SIZE - 1;
    private static final AtomicReferenceArray<HeaderEntry> HEADER_CACHE =
            new AtomicReferenceArray<>(64);
    private static final AtomicReferenceArray<AttachmentEntry> ATTACHMENTS_CACHE =
            new AtomicReferenceArray<>(64);
    // Weak keys alone are insufficient: a factory itself refers back to its ClassLoader.
    private static final Map<ClassLoader, WeakReference<SerializerFactory>> SERIALIZER_FACTORIES = new WeakHashMap<>();
    private static final int MAX_FACTORY_HINTS = 64;
    // Lock-free single-entry weak fast path for the dominant single-ClassLoader case.
    private static volatile FactoryHint lastFactoryHint;

    private NativeDubboCodec() {}

    private static int powerOfTwoPoolSize(int requested) {
        int clamped = Math.max(1, Math.min(32, requested));
        int size = 1;
        while (size < clamped) {
            size <<= 1;
        }
        return size;
    }

    public static byte[] encodeRequest(MethodPlan plan, Object[] args, int timeoutMs) {
        try (EncodedRequest request = encodeBorrowedRequest(plan, args, timeoutMs)) {
            return java.util.Arrays.copyOf(request.bytes(), request.length());
        }
    }

    public static EncodedRequest encodeBorrowedRequest(MethodPlan plan, Object[] args, int timeoutMs) {
        return encodeBorrowedRequest(plan, args, timeoutMs, serializerFactory(plan), encodedHeader(plan));
    }

    static EncodedRequest encodeBorrowedRequest(MethodPlan plan, Object[] args, int timeoutMs,
            SerializerFactory factory) {
        return encodeBorrowedRequest(plan, args, timeoutMs, factory, encodedHeader(plan));
    }

    static EncodedRequest encodeBorrowedRequest(MethodPlan plan, Object[] args, int timeoutMs,
            SerializerFactory factory, byte[] headerBytes) {
        return encodeBorrowedRequest(plan, args, timeoutMs, factory, headerBytes, encodedAttachments(plan, timeoutMs));
    }

    static EncodedRequest encodeBorrowedRequest(MethodPlan plan, Object[] args, int timeoutMs,
            SerializerFactory factory, byte[] headerBytes, byte[] attachmentBytes) {
        Objects.requireNonNull(args, "args");
        RequestCodec codec = borrowRequestCodec();
        boolean transferred = false;
        boolean usedOutput = false;
        try {
            ReusableByteArrayOutputStream bytes = codec.bytes;
            bytes.reset();
            bytes.write(headerBytes, 0, headerBytes.length);
            if (args.length > 0) {
                Hessian2Output out = codec.output;
                usedOutput = true;
                out.init(bytes);
                out.setSerializerFactory(factory);
                for (Object arg : args) {
                    out.writeObject(arg);
                }
                out.flush();
            }
            bytes.write(attachmentBytes, 0, attachmentBytes.length);
            transferred = true;
            return new EncodedRequest(codec);
        } catch (IOException e) {
            throw new DubboConsumerException("Failed to encode native Dubbo request for "
                    + plan.serviceName + "." + plan.methodName, e);
        } finally {
            if (usedOutput) {
                // free() clears object/class references and detaches the output stream, even on failure.
                codec.output.free();
                codec.output.setSerializerFactory(null);
            }
            if (!transferred) release(codec);
        }
    }

    private static RequestCodec borrowRequestCodec() {
        int start = (int) Thread.currentThread().threadId() & REQUEST_CODECS_MASK;
        int len = REQUEST_CODECS.length();
        for (int i = 0; i < len; i++) {
            RequestCodec codec = REQUEST_CODECS.getAndSet((start + i) & REQUEST_CODECS_MASK, null);
            if (codec != null) return codec;
        }
        // Concurrent/reentrant calls own independent codecs; excess instances are not retained.
        return new RequestCodec();
    }

    private static ResponseCodec borrowResponseCodec() {
        int start = (int) Thread.currentThread().threadId() & RESPONSE_CODECS_MASK;
        int len = RESPONSE_CODECS.length();
        for (int i = 0; i < len; i++) {
            ResponseCodec codec = RESPONSE_CODECS.getAndSet((start + i) & RESPONSE_CODECS_MASK, null);
            if (codec != null) return codec;
        }
        return new ResponseCodec();
    }

    private static void release(ResponseCodec codec) {
        int start = (int) Thread.currentThread().threadId() & RESPONSE_CODECS_MASK;
        int len = RESPONSE_CODECS.length();
        for (int i = 0; i < len; i++) {
            if (RESPONSE_CODECS.compareAndSet((start + i) & RESPONSE_CODECS_MASK, null, codec)) {
                return;
            }
        }
    }

    @SuppressWarnings("unchecked")
    public static <R> R decodeResponse(byte[] body, MethodPlan plan) {
        return decodeResponse(body, plan, serializerFactory(plan));
    }

    @SuppressWarnings("unchecked")
    static <R> R decodeResponse(byte[] body, MethodPlan plan, SerializerFactory factory) {
        Objects.requireNonNull(body, "body");
        ResponseCodec codec = borrowResponseCodec();
        ReusableByteArrayInputStream stream = codec.stream;
        Hessian2Input in = codec.input;
        boolean reusable = false;
        try {
            stream.reset(body);
            in.init(stream);
            in.setSerializerFactory(factory);
            int flag = in.readInt();
            Object value = null;
            boolean exception = false;
            switch (flag) {
                case RESPONSE_NULL_VALUE -> { }
                case RESPONSE_VALUE -> value = in.readObject(plan.returnType);
                case RESPONSE_NULL_VALUE_WITH_ATTACHMENTS -> {
                    in.readObject(Map.class);
                }
                case RESPONSE_VALUE_WITH_ATTACHMENTS -> {
                    value = in.readObject(plan.returnType);
                    in.readObject(Map.class);
                }
                case RESPONSE_WITH_EXCEPTION, RESPONSE_WITH_EXCEPTION_WITH_ATTACHMENTS -> {
                    value = in.readObject();
                    exception = true;
                    if (flag == RESPONSE_WITH_EXCEPTION_WITH_ATTACHMENTS) {
                        in.readObject(Map.class);
                    }
                }
                default -> throw new DubboConsumerException("Unknown native Dubbo response flag " + flag);
            }
            // Hessian buffers ahead: the underlying stream's available() cannot prove exhaustion.
            if (in.read() != -1) throw new IOException("Trailing bytes after native Dubbo response");
            // Stream is cleanly exhausted (_offset == _length); safe to reset and reuse if bounded.
            if (body.length <= RESPONSE_CODEC_RETAIN_MAX_BYTES) {
                in.resetBuffer();
                reusable = true;
            }
            if (exception) {
                if (value instanceof Throwable throwable) {
                    throw new DubboConsumerException("Native Dubbo provider exception for "
                            + plan.serviceName + "." + plan.methodName, throwable);
                }
                throw new DubboConsumerException("Native Dubbo provider returned exception payload: " + value);
            }
            if (plan.returnType == Void.TYPE || plan.returnType == Void.class) {
                return null;
            }
            return (R) value;
        } catch (IOException e) {
            throw new DubboConsumerException("Failed to decode native Dubbo response for "
                    + plan.serviceName + "." + plan.methodName, e);
        } finally {
            in.free();
            in.setSerializerFactory(null);
            in.init(null);
            stream.clear();
            if (reusable) {
                release(codec);
            }
        }
    }

    static byte[] preencodeHeader(MethodPlan plan) {
        try {
            ReusableByteArrayOutputStream bytes = new ReusableByteArrayOutputStream(128);
            Hessian2Output out = new Hessian2Output(bytes);
            try {
                out.writeString(DUBBO_PROTOCOL_VERSION);
                out.writeString(plan.serviceName);
                out.writeString(plan.version);
                out.writeString(plan.methodName);
                out.writeString(plan.parameterTypesDesc);
                out.flush();
                return bytes.toByteArray();
            } finally {
                out.free();
            }
        } catch (IOException e) {
            throw new DubboConsumerException("Failed to pre-encode native Dubbo header for "
                    + plan.serviceName + "." + plan.methodName, e);
        }
    }

    private static byte[] encodedHeader(MethodPlan plan) {
        int hash = Objects.hashCode(plan.serviceName);
        hash = 31 * hash + Objects.hashCode(plan.version);
        hash = 31 * hash + Objects.hashCode(plan.methodName);
        hash = 31 * hash + Objects.hashCode(plan.parameterTypesDesc);
        int slot = hash & (HEADER_CACHE.length() - 1);
        HeaderEntry entry = HEADER_CACHE.get(slot);
        if (entry != null && entry.matches(plan)) {
            return entry.encodedBytes;
        }
        byte[] encoded = preencodeHeader(plan);
        HEADER_CACHE.set(slot, new HeaderEntry(
                plan.serviceName, plan.version, plan.methodName, plan.parameterTypesDesc, encoded));
        return encoded;
    }

    private static byte[] encodedAttachments(MethodPlan plan, int timeoutMs) {
        int hash = Objects.hashCode(plan.serviceName);
        hash = 31 * hash + Objects.hashCode(plan.group);
        hash = 31 * hash + Objects.hashCode(plan.version);
        hash = 31 * hash + timeoutMs;
        int slot = hash & (ATTACHMENTS_CACHE.length() - 1);
        AttachmentEntry entry = ATTACHMENTS_CACHE.get(slot);
        if (entry != null && entry.matches(plan, timeoutMs)) {
            return entry.encodedBytes;
        }
        byte[] encoded = preencodeAttachments(createAttachments(plan, timeoutMs));
        // Collisions replace metadata only. Each caller keeps its own immutable byte[].
        ATTACHMENTS_CACHE.set(slot, new AttachmentEntry(
                plan.serviceName, plan.group, plan.version, timeoutMs, encoded));
        return encoded;
    }

    static byte[] preencodeAttachments(MethodPlan plan, int timeoutMs) {
        return preencodeAttachments(createAttachments(plan, timeoutMs));
    }

    private static byte[] preencodeAttachments(Map<String, Object> values) {
        try {
            ReusableByteArrayOutputStream bytes = new ReusableByteArrayOutputStream(160);
            Hessian2Output out = new Hessian2Output(bytes);
            try {
                out.writeMapBegin(null);
                for (Map.Entry<String, Object> entry : values.entrySet()) {
                    out.writeString(entry.getKey());
                    Object val = entry.getValue();
                    out.writeString(val == null ? null : val.toString());
                }
                out.writeMapEnd();
                out.flush();
                return bytes.toByteArray();
            } finally {
                out.free();
            }
        } catch (IOException e) {
            throw new DubboConsumerException("Failed to pre-encode native Dubbo attachments", e);
        }
    }

    static int retainedAttachmentCount() {
        int count = 0;
        for (int slot = 0; slot < ATTACHMENTS_CACHE.length(); slot++) {
            if (ATTACHMENTS_CACHE.get(slot) != null) count++;
        }
        return count;
    }

    private static Map<String, Object> createAttachments(MethodPlan plan, int timeoutMs) {
        Map<String, Object> map = new HashMap<>(8);
        map.put("interface", plan.serviceName);
        map.put("path", plan.serviceName);
        map.put("side", "consumer");
        map.put("timeout", Integer.toString(timeoutMs));
        map.put("dubbo", DUBBO_PROTOCOL_VERSION);
        if (plan.group != null) {
            map.put("group", plan.group);
        }
        if (plan.version != null) {
            map.put("version", plan.version);
        }
        return Map.copyOf(map);
    }

    static SerializerFactory serializerFactory(MethodPlan plan) {
        ClassLoader loader = plan.codecClassLoader == null ? NativeDubboCodec.class.getClassLoader() : plan.codecClassLoader;
        FactoryHint cached = lastFactoryHint;
        if (cached != null && cached.loaderRef.get() == loader) {
            SerializerFactory factory = cached.factoryRef.get();
            if (factory != null) {
                return factory;
            }
        }
        synchronized (SERIALIZER_FACTORIES) {
            WeakReference<SerializerFactory> hint = SERIALIZER_FACTORIES.get(loader);
            SerializerFactory factory = hint == null ? null : hint.get();
            if (factory == null) {
                factory = new SerializerFactory(loader);
                if (SERIALIZER_FACTORIES.size() >= MAX_FACTORY_HINTS) {
                    var entries = SERIALIZER_FACTORIES.keySet().iterator();
                    if (entries.hasNext()) { entries.next(); entries.remove(); }
                }
                SERIALIZER_FACTORIES.put(loader, new WeakReference<>(factory));
            }
            lastFactoryHint = new FactoryHint(loader, factory);
            return factory;
        }
    }

    private static void release(RequestCodec codec) {
        codec.bytes.reset();
        if (codec.bytes.capacity() <= REQUEST_BUFFER_RETAIN_MAX_BYTES) {
            int start = (int) Thread.currentThread().threadId() & REQUEST_CODECS_MASK;
            int len = REQUEST_CODECS.length();
            for (int i = 0; i < len; i++) {
                if (REQUEST_CODECS.compareAndSet((start + i) & REQUEST_CODECS_MASK, null, codec)) break;
            }
        }
    }

    /** Borrowed until JNI has copied the exact range; never retained by an asynchronous operation. */
    public static final class EncodedRequest implements BorrowedRequest {
        private RequestCodec codec;
        private EncodedRequest(RequestCodec codec) { this.codec = codec; }
        public byte[] bytes() { return Objects.requireNonNull(codec, "Request already released").bytes.buffer(); }
        public int length() { return Objects.requireNonNull(codec, "Request already released").bytes.size(); }
        @Override public void close() {
            RequestCodec current = codec;
            if (current != null) { codec = null; release(current); }
        }
    }

    public record MethodPlan(
            String serviceName,
            String group,
            String version,
            String methodName,
            Class<?> returnType,
            Class<?>[] parameterTypes,
            String parameterTypesDesc,
            ClassLoader codecClassLoader) {}

    private record HeaderEntry(String serviceName, String version, String methodName,
            String parameterTypesDesc, byte[] encodedBytes) {
        private boolean matches(MethodPlan plan) {
            return Objects.equals(serviceName, plan.serviceName)
                    && Objects.equals(version, plan.version)
                    && Objects.equals(methodName, plan.methodName)
                    && Objects.equals(parameterTypesDesc, plan.parameterTypesDesc);
        }
    }

    private record AttachmentEntry(String serviceName, String group, String version,
            int timeoutMs, byte[] encodedBytes) {
        private boolean matches(MethodPlan plan, int timeout) {
            return timeoutMs == timeout
                    && Objects.equals(serviceName, plan.serviceName)
                    && Objects.equals(group, plan.group)
                    && Objects.equals(version, plan.version);
        }
    }

    private static final class FactoryHint {
        private final WeakReference<ClassLoader> loaderRef;
        private final WeakReference<SerializerFactory> factoryRef;

        private FactoryHint(ClassLoader loader, SerializerFactory factory) {
            this.loaderRef = new WeakReference<>(loader);
            this.factoryRef = new WeakReference<>(factory);
        }
    }

    /** Unsynchronized growable buffer; each RequestCodec is exclusively owned while borrowed. */
    private static final class ReusableByteArrayOutputStream extends OutputStream {
        private byte[] buf;
        private int count;

        private ReusableByteArrayOutputStream(int size) {
            this.buf = new byte[Math.max(64, size)];
        }

        private void ensureCapacity(int minCapacity) {
            if (minCapacity > buf.length) {
                int newCapacity = Math.max(minCapacity, buf.length << 1);
                buf = Arrays.copyOf(buf, newCapacity);
            }
        }

        @Override
        public void write(int b) {
            ensureCapacity(count + 1);
            buf[count++] = (byte) b;
        }

        @Override
        public void write(byte[] b, int off, int len) {
            if (len == 0) {
                return;
            }
            ensureCapacity(count + len);
            System.arraycopy(b, off, buf, count, len);
            count += len;
        }

        private void reset() {
            count = 0;
        }

        private int size() {
            return count;
        }

        private byte[] toByteArray() {
            return Arrays.copyOf(buf, count);
        }

        private int capacity() {
            return buf.length;
        }

        private byte[] buffer() {
            return buf;
        }
    }

    private static final class ReusableByteArrayInputStream extends InputStream {
        private static final byte[] EMPTY = new byte[0];
        private byte[] buf = EMPTY;
        private int pos;
        private int count;

        void reset(byte[] source) {
            this.buf = source;
            this.pos = 0;
            this.count = source.length;
        }

        void clear() {
            this.buf = EMPTY;
            this.pos = 0;
            this.count = 0;
        }

        @Override
        public int read() {
            return pos < count ? (buf[pos++] & 0xff) : -1;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (len == 0) return 0;
            int avail = count - pos;
            if (avail <= 0) return -1;
            int copied = Math.min(len, avail);
            System.arraycopy(buf, pos, b, off, copied);
            pos += copied;
            return copied;
        }

        @Override
        public int available() {
            return count - pos;
        }
    }

    private static final class RequestCodec {
        private final ReusableByteArrayOutputStream bytes =
                new ReusableByteArrayOutputStream(REQUEST_BUFFER_INITIAL_BYTES);
        private final Hessian2Output output = new Hessian2Output();
    }

    private static final class ResponseCodec {
        private final ReusableByteArrayInputStream stream = new ReusableByteArrayInputStream();
        private final Hessian2Input input = new Hessian2Input(stream);
    }
}
