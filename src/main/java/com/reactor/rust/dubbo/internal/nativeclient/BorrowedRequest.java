package com.reactor.rust.dubbo.internal.nativeclient;

/**
 * Codec-free view of an encoded request that is borrowed until JNI has copied the exact range.
 * Native invokers depend only on this type, so loading them never resolves the optional Hessian codec.
 */
public interface BorrowedRequest extends AutoCloseable {
    byte[] bytes();

    int length();

    @Override
    void close();
}
