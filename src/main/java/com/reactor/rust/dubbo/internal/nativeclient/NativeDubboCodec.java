package com.reactor.rust.dubbo.internal.nativeclient;

import com.reactor.rust.dubbo.DubboConsumerException;

import com.alibaba.com.caucho.hessian.io.Hessian2Input;
import com.alibaba.com.caucho.hessian.io.Hessian2Output;
import com.alibaba.com.caucho.hessian.io.SerializerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.ref.WeakReference;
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
    // A process bound, not a ThreadLocal: arbitrary caller/virtual threads cannot grow retention.
    private static final AtomicReferenceArray<RequestCodec> REQUEST_CODECS = new AtomicReferenceArray<>(2);
    private static final AtomicReferenceArray<AttachmentEntry> ATTACHMENTS_CACHE =
            new AtomicReferenceArray<>(64);
    // Weak keys alone are insufficient: a factory itself refers back to its ClassLoader.
    private static final Map<ClassLoader, WeakReference<SerializerFactory>> SERIALIZER_FACTORIES = new WeakHashMap<>();
    private static final int MAX_FACTORY_HINTS = 64;

    private NativeDubboCodec() {}

    public static byte[] encodeRequest(MethodPlan plan, Object[] args, int timeoutMs) {
        try (EncodedRequest request = encodeBorrowedRequest(plan, args, timeoutMs)) {
            return java.util.Arrays.copyOf(request.bytes(), request.length());
        }
    }

    public static EncodedRequest encodeBorrowedRequest(MethodPlan plan, Object[] args, int timeoutMs) {
        return encodeBorrowedRequest(plan, args, timeoutMs, serializerFactory(plan));
    }

    static EncodedRequest encodeBorrowedRequest(MethodPlan plan, Object[] args, int timeoutMs,
            SerializerFactory factory) {
        RequestCodec codec = borrowRequestCodec();
        boolean transferred = false;
        try {
            ReusableByteArrayOutputStream bytes = codec.bytes;
            bytes.reset();
            Hessian2Output out = codec.output;
            out.init(bytes);
            out.setSerializerFactory(factory);
            out.writeString(DUBBO_PROTOCOL_VERSION);
            out.writeString(plan.serviceName);
            out.writeString(plan.version);
            out.writeString(plan.methodName);
            out.writeString(plan.parameterTypesDesc);
            for (Object arg : args) {
                out.writeObject(arg);
            }
            out.writeObject(attachments(plan, timeoutMs));
            out.flush();
            transferred = true;
            return new EncodedRequest(codec);
        } catch (IOException e) {
            throw new DubboConsumerException("Failed to encode native Dubbo request for "
                    + plan.serviceName + "." + plan.methodName, e);
        } finally {
            // free() clears object/class references and detaches the output stream, even on failure.
            codec.output.free();
            codec.output.setSerializerFactory(null);
            if (!transferred) release(codec);
        }
    }

    private static RequestCodec borrowRequestCodec() {
        for (int slot = 0; slot < REQUEST_CODECS.length(); slot++) {
            RequestCodec codec = REQUEST_CODECS.getAndSet(slot, null);
            if (codec != null) return codec;
        }
        // Concurrent/reentrant calls own independent codecs; excess instances are not retained.
        return new RequestCodec();
    }

    @SuppressWarnings("unchecked")
    public static <R> R decodeResponse(byte[] body, MethodPlan plan) {
        return decodeResponse(body, plan, serializerFactory(plan));
    }

    @SuppressWarnings("unchecked")
    static <R> R decodeResponse(byte[] body, MethodPlan plan, SerializerFactory factory) {
        Hessian2Input in = new Hessian2Input(new ByteArrayInputStream(body));
        try {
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
        }
    }

    private static Map<String, Object> attachments(MethodPlan plan, int timeoutMs) {
        int hash = Objects.hashCode(plan.serviceName);
        hash = 31 * hash + Objects.hashCode(plan.group);
        hash = 31 * hash + Objects.hashCode(plan.version);
        hash = 31 * hash + timeoutMs;
        int slot = hash & (ATTACHMENTS_CACHE.length() - 1);
        AttachmentEntry entry = ATTACHMENTS_CACHE.get(slot);
        if (entry != null && entry.matches(plan, timeoutMs)) {
            return entry.values;
        }
        Map<String, Object> values = createAttachments(plan, timeoutMs);
        // Collisions replace metadata only. Each caller keeps its own immutable map.
        ATTACHMENTS_CACHE.set(slot, new AttachmentEntry(
                plan.serviceName, plan.group, plan.version, timeoutMs, values));
        return values;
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
            return factory;
        }
    }

    private static void release(RequestCodec codec) {
        codec.bytes.reset();
        if (codec.bytes.capacity() <= REQUEST_BUFFER_RETAIN_MAX_BYTES) {
            for (int slot = 0; slot < REQUEST_CODECS.length(); slot++) {
                if (REQUEST_CODECS.compareAndSet(slot, null, codec)) break;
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

    private record AttachmentEntry(String serviceName, String group, String version,
            int timeoutMs, Map<String, Object> values) {
        private boolean matches(MethodPlan plan, int timeout) {
            return timeoutMs == timeout
                    && Objects.equals(serviceName, plan.serviceName)
                    && Objects.equals(group, plan.group)
                    && Objects.equals(version, plan.version);
        }
    }

    private static final class ReusableByteArrayOutputStream extends ByteArrayOutputStream {
        private ReusableByteArrayOutputStream(int size) {
            super(Math.max(64, size));
        }

        private int capacity() {
            return buf.length;
        }
        private byte[] buffer() { return buf; }
    }

    private static final class RequestCodec {
        private final ReusableByteArrayOutputStream bytes =
                new ReusableByteArrayOutputStream(REQUEST_BUFFER_INITIAL_BYTES);
        private final Hessian2Output output = new Hessian2Output();
    }
}
