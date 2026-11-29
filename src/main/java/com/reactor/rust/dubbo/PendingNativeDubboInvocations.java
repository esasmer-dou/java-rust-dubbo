package com.reactor.rust.dubbo;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

final class PendingNativeDubboInvocations {

    private final AtomicLong callbackIds = new AtomicLong(1);
    private final ConcurrentHashMap<Long, PendingInvoke<?>> pending = new ConcurrentHashMap<>();
    private final AtomicBoolean guardActive = new AtomicBoolean();
    private final AtomicLong guardTasks = new AtomicLong();
    private final java.util.HashSet<Integer> clients = new java.util.HashSet<>();
    private volatile boolean hasClients;
    private final BiConsumer<Void, Throwable> guardAction = (ignored, error) -> {
        try {
            expirePending(System.nanoTime());
        } finally {
            synchronized (this) {
                guardActive.set(false);
                if (hasClients || !pending.isEmpty()) startGuard();
            }
        }
    };

    PendingCall begin(int clientId) {
        long callbackId = nextCallbackId();
        PendingCall call = new PendingCall(clientId, callbackId);
        pending.put(callbackId, call);
        return call;
    }

    PendingNativeResponseCall beginNativeResponse(int clientId) {
        long callbackId = nextCallbackId();
        PendingNativeResponseCall call = new PendingNativeResponseCall(clientId, callbackId);
        pending.put(callbackId, call);
        return call;
    }

    void accepted(PendingCall call, int timeoutMs) {
        accepted((PendingInvoke<?>) call, timeoutMs);
    }

    void accepted(PendingNativeResponseCall call, int timeoutMs) {
        accepted((PendingInvoke<?>) call, timeoutMs);
    }

    private void accepted(PendingInvoke<?> invocation, int timeoutMs) {
        long guardTimeoutMs = Math.max(1L, timeoutMs) + 1_000L;
        invocation.guardDeadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(guardTimeoutMs);
        if (invocation.isDone()) pending.remove(invocation.callbackId(), invocation);
    }

    // Rust owns the RPC deadline. This is the existing +1s lost-callback guard,
    // shared across active calls instead of allocating/cancelling a timer per RPC.
    private void startGuard() {
        if (guardActive.compareAndSet(false, true)) {
            guardTasks.incrementAndGet();
            var timer = new CompletableFuture<Void>();
            // Register before arming: a delayed caller must not run callbacks under the lifecycle lock.
            timer.whenComplete(guardAction);
            timer.completeOnTimeout(null, 50, TimeUnit.MILLISECONDS);
        }
    }

    synchronized void primeGuard() {
        if (hasClients) startGuard();
    }

    synchronized void openClient(int clientId) {
        clients.add(clientId);
        hasClients = true;
        // Schedule at client initialization, never from the per-RPC submission graph.
        startGuard();
    }

    void expirePending(long nowNanos) {
        for (var entry : pending.entrySet()) {
            PendingInvoke<?> invocation = entry.getValue();
            if (invocation.future().isDone()) {
                pending.remove(entry.getKey(), invocation);
            } else if (invocation.guardDeadlineNanos != 0
                    && nowNanos - invocation.guardDeadlineNanos >= 0
                    && pending.remove(entry.getKey(), invocation)) {
                invocation.future().completeExceptionally(new TimeoutException());
            }
        }
    }

    long guardTasksForTest() {
        return guardTasks.get();
    }

    synchronized boolean guardActiveForTest() {
        return guardActive.get();
    }

    void rejected(PendingCall call, String message) {
        rejected(call.callbackId(), call.future(), message);
    }

    void rejected(PendingNativeResponseCall call, String message) {
        rejected(call.callbackId(), call.future(), message);
    }

    void rejected(PendingCall call, Throwable error) {
        rejected(call.callbackId(), call.future(), error);
    }

    void rejected(PendingNativeResponseCall call, Throwable error) {
        rejected(call.callbackId(), call.future(), error);
    }

    private void rejected(long callbackId, CompletableFuture<?> future, String message) {
        if (pending.remove(callbackId) != null) {
            future.completeExceptionally(new DubboConsumerException(message));
        }
    }

    private void rejected(long callbackId, CompletableFuture<?> future, Throwable error) {
        if (pending.remove(callbackId) != null) {
            RuntimeException failure = error instanceof RuntimeException runtime
                    ? runtime
                    : new DubboConsumerException("Native Dubbo async invocation failed", error);
            future.completeExceptionally(failure);
        }
    }

    @SuppressWarnings("unchecked")
    void complete(long callbackId, byte[] responseBody, String errorMessage) {
        PendingInvoke<?> invocation = pending.remove(callbackId);
        if (invocation == null) {
            return;
        }
        if (errorMessage == null) {
            ((CompletableFuture<byte[]>) invocation.future()).complete(responseBody);
        } else {
            invocation.future().completeExceptionally(new DubboConsumerException(errorMessage));
        }
    }

    @SuppressWarnings("unchecked")
    boolean completeNativeResponse(
            long callbackId,
            int nativeResponseId,
            int statusCode,
            String contentType,
            String headers,
            String errorMessage) {
        PendingInvoke<?> invocation = pending.remove(callbackId);
        if (invocation == null) {
            return false;
        }
        if (errorMessage == null && nativeResponseId > 0) {
            return ((CompletableFuture<NativeResponseHandle>) invocation.future()).complete(
                    new NativeResponseHandle(nativeResponseId, statusCode, contentType, headers));
        } else if (errorMessage == null) {
            invocation.future().completeExceptionally(new DubboConsumerException(
                    "Native Dubbo returned an invalid HTTP response handle"));
        } else {
            invocation.future().completeExceptionally(new DubboConsumerException(errorMessage));
        }
        return false;
    }

    void closeClient(int clientId, RuntimeException error) {
        synchronized (this) {
            clients.remove(clientId);
            hasClients = !clients.isEmpty();
        }
        for (var entry : pending.entrySet()) {
            PendingInvoke<?> invocation = entry.getValue();
            if (invocation.clientId() == clientId && pending.remove(entry.getKey(), invocation)) {
                invocation.future().completeExceptionally(error);
            }
        }
    }

    int size() {
        return pending.size();
    }

    private long nextCallbackId() {
        long callbackId = callbackIds.getAndIncrement();
        if (callbackId > 0) {
            return callbackId;
        }
        throw new IllegalStateException("Native Dubbo callback id space exhausted");
    }

    static final class PendingCall extends PendingInvoke<byte[]> {
        private PendingCall(int clientId, long callbackId) { super(clientId, callbackId); }
    }

    static final class PendingNativeResponseCall extends PendingInvoke<NativeResponseHandle> {
        private PendingNativeResponseCall(int clientId, long callbackId) { super(clientId, callbackId); }
    }

    private abstract static class PendingInvoke<T> extends CompletableFuture<T> {
        private final int clientId;
        private final long callbackId;
        private volatile long guardDeadlineNanos;

        private PendingInvoke(int clientId, long callbackId) {
            this.clientId = clientId;
            this.callbackId = callbackId;
        }

        int clientId() { return clientId; }
        long callbackId() { return callbackId; }
        CompletableFuture<T> future() { return this; }
    }
}
