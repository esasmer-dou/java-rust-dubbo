package com.reactor.rust.dubbo;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReferenceArray;

/** Generated accessor transport only. Hessian serialization belongs to Rust. */
public final class NativeRequestWriter implements AutoCloseable {
    private static final int LIMIT = 16 * 1024 * 1024;
    private static final int POOL_SIZE = 16;
    private static final int POOL_MASK = POOL_SIZE - 1;
    private static final AtomicReferenceArray<byte[]> POOL = new AtomicReferenceArray<>(POOL_SIZE);
    private byte[] bytes;
    private int length;
    private int nodes;

    private NativeRequestWriter(byte[] bytes) { this.bytes = bytes; }

    public static NativeRequestWriter borrow() {
        int start = (int) Thread.currentThread().threadId() & POOL_MASK;
        for (int i = 0; i < POOL_SIZE; i++) {
            byte[] bytes = POOL.getAndSet((start + i) & POOL_MASK, null);
            if (bytes != null) return new NativeRequestWriter(bytes);
        }
        return new NativeRequestWriter(new byte[256]);
    }

    public boolean present(Object value) {
        if (++nodes > 65536) throw new IllegalArgumentException("Native request exceeds 65536 values");
        reserve(1); bytes[length++] = (byte) (value == null ? 0 : 1);
        return value != null;
    }

    public boolean list(List<?> value) {
        if (!present(value)) return false;
        int size = value.size();
        if (size < 0 || size > 4096) throw new IllegalArgumentException("Native request list exceeds 4096 values");
        integer(size); return true;
    }

    public void value(int value) { present(Boolean.TRUE); integer(value); }
    public void value(long value) { present(Boolean.TRUE); wide(value); }
    public void value(boolean value) { present(Boolean.TRUE); reserve(1); bytes[length++] = (byte) (value ? 1 : 0); }
    public void value(double value) { present(Boolean.TRUE); wide(Double.doubleToRawLongBits(value)); }
    public void value(Integer value) { if (value == null) present(null); else value(value.intValue()); }
    public void value(Long value) { if (value == null) present(null); else value(value.longValue()); }
    public void value(Boolean value) { if (value == null) present(null); else value(value.booleanValue()); }
    public void value(Double value) { if (value == null) present(null); else value(value.doubleValue()); }
    public void value(String value) {
        if (!present(value)) return;
        int charLen = value.length();
        if (charLen > (LIMIT - 4) / 2) throw new IllegalArgumentException("Native request string exceeds byte budget");
        reserve(4 + charLen * 2);
        byte[] buf = this.bytes;
        int pos = this.length;
        buf[pos++] = (byte) (charLen >>> 24);
        buf[pos++] = (byte) (charLen >>> 16);
        buf[pos++] = (byte) (charLen >>> 8);
        buf[pos++] = (byte) charLen;
        for (int i = 0; i < charLen; i++) {
            char c = value.charAt(i);
            buf[pos++] = (byte) (c >>> 8);
            buf[pos++] = (byte) c;
        }
        this.length = pos;
    }

    private void integer(int value) {
        reserve(4);
        byte[] buf = this.bytes;
        int pos = this.length;
        buf[pos++] = (byte) (value >>> 24);
        buf[pos++] = (byte) (value >>> 16);
        buf[pos++] = (byte) (value >>> 8);
        buf[pos++] = (byte) value;
        this.length = pos;
    }
    private void wide(long value) {
        reserve(8);
        byte[] buf = this.bytes;
        int pos = this.length;
        buf[pos++] = (byte) (value >>> 56);
        buf[pos++] = (byte) (value >>> 48);
        buf[pos++] = (byte) (value >>> 40);
        buf[pos++] = (byte) (value >>> 32);
        buf[pos++] = (byte) (value >>> 24);
        buf[pos++] = (byte) (value >>> 16);
        buf[pos++] = (byte) (value >>> 8);
        buf[pos++] = (byte) value;
        this.length = pos;
    }
    private void reserve(int additional) {
        if (bytes == null) throw new IllegalStateException("Native request lease is closed");
        if (additional < 0 || length > LIMIT - additional) throw new IllegalArgumentException("Native request exceeds 16 MiB");
        int required = length + additional;
        if (required > bytes.length) bytes = Arrays.copyOf(bytes, Math.min(LIMIT, Math.max(required, bytes.length * 2)));
    }
    public byte[] bytes() {
        if (bytes == null) throw new IllegalStateException("Native request lease is closed");
        return bytes;
    }
    public int length() {
        if (bytes == null) throw new IllegalStateException("Native request lease is closed");
        return length;
    }

    @Override public void close() {
        byte[] released = bytes; bytes = null;
        if (released == null) return;
        Arrays.fill(released, 0, length, (byte) 0);
        if (released.length <= 4096) {
            int start = (int) Thread.currentThread().threadId() & POOL_MASK;
            for (int i = 0; i < POOL_SIZE; i++) {
                if (POOL.compareAndSet((start + i) & POOL_MASK, null, released)) break;
            }
        }
    }
}
