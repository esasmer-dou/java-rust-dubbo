package com.reactor.rust.dubbo;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.BiConsumer;

final class PendingNativeDubboInvocations implements BiConsumer<Void, Throwable> {

    // Power-of-two direct-mapped slot table eliminates Long boxing and CHM.Node allocation on the hot path.
    private static final int SLOT_CAPACITY = 2048;
    private static final int SLOT_MASK = SLOT_CAPACITY - 1;

    private final AtomicLong callbackIds = new AtomicLong(1);
    private final AtomicReferenceArray<PendingInvoke<?>> slots = new AtomicReferenceArray<>(SLOT_CAPACITY);
    private final ConcurrentHashMap<Long, PendingInvoke<?>> overflow = new ConcurrentHashMap<>();
    private final AtomicInteger activeCount = new AtomicInteger();
    private final AtomicInteger overflowCount = new AtomicInteger();
    private final AtomicBoolean guardActive = new AtomicBoolean();
    private final AtomicLong guardTasks = new AtomicLong();
    private final java.util.HashSet<Integer> clients = new java.util.HashSet<>();
    private volatile boolean hasClients;

    @Override
    public void accept(Void ignored, Throwable error) {
        try {
            expirePending(System.nanoTime());
        } finally {
            synchronized (this) {
                guardActive.set(false);
                // Park at 0 Hz when no calls are active; begin() wakes the guard on the next live RPC.
                if (activeCount.get() > 0) startGuard();
            }
        }
    }

    PendingCall begin(int clientId) {
        long callbackId = nextCallbackId();
        PendingCall call = new PendingCall(clientId, callbackId);
        register(call);
        return call;
    }

    PendingNativeResponseCall beginNativeResponse(int clientId) {
        long callbackId = nextCallbackId();
        PendingNativeResponseCall call = new PendingNativeResponseCall(clientId, callbackId);
        register(call);
        return call;
    }

    private void register(PendingInvoke<?> call) {
        int slot = slotIndex(call.callbackId());
        activeCount.incrementAndGet();
        call.slotIndex = slot;
        if (!slots.compareAndSet(slot, null, call)) {
            call.slotIndex = -1;
            overflowCount.incrementAndGet();
            overflow.put(call.callbackId(), call);
        }
        // Dekker-ordered with guardAction's guardActive.set(false) -> activeCount.get() check.
        if (hasClients && !guardActive.get()) {
            wakeGuard();
        }
    }

    private synchronized void wakeGuard() {
        if (hasClients && activeCount.get() > 0) {
            startGuard();
        }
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
        if (invocation.isDone()) removeExact(invocation);
    }

    // Rust owns the RPC deadline. This is the existing +1s lost-callback guard,
    // shared across active calls instead of allocating/cancelling a timer per RPC.
    private void startGuard() {
        if (guardActive.compareAndSet(false, true)) {
            guardTasks.incrementAndGet();
            var timer = new CompletableFuture<Void>();
            // Register before arming: a delayed caller must not run callbacks under the lifecycle lock.
            timer.whenComplete(this);
            timer.completeOnTimeout(null, 50, TimeUnit.MILLISECONDS);
        }
    }

    synchronized void primeGuard() {
        if (hasClients) startGuard();
    }

    synchronized void openClient(int clientId) {
        clients.add(clientId);
        hasClients = true;
        // Schedule once at client initialization, then park when idle.
        startGuard();
    }

    void expirePending(long nowNanos) {
        if (activeCount.get() == 0) {
            return;
        }
        for (int i = 0; i < SLOT_CAPACITY; i++) {
            PendingInvoke<?> invocation = slots.get(i);
            if (invocation == null) {
                continue;
            }
            if (invocation.future().isDone()) {
                if (slots.compareAndSet(i, invocation, null)) {
                    activeCount.decrementAndGet();
                }
            } else if (invocation.guardDeadlineNanos != 0
                    && nowNanos - invocation.guardDeadlineNanos >= 0
                    && slots.compareAndSet(i, invocation, null)) {
                activeCount.decrementAndGet();
                invocation.future().completeExceptionally(new TimeoutException());
            }
        }
        if (overflowCount.get() > 0) {
            for (var entry : overflow.entrySet()) {
                PendingInvoke<?> invocation = entry.getValue();
                if (invocation.future().isDone()) {
                    if (overflow.remove(entry.getKey(), invocation)) {
                        overflowCount.decrementAndGet();
                        activeCount.decrementAndGet();
                    }
                } else if (invocation.guardDeadlineNanos != 0
                        && nowNanos - invocation.guardDeadlineNanos >= 0
                        && overflow.remove(entry.getKey(), invocation)) {
                    overflowCount.decrementAndGet();
                    activeCount.decrementAndGet();
                    invocation.future().completeExceptionally(new TimeoutException());
                }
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
        rejectInvocation(call, new DubboConsumerException(message));
    }

    void rejected(PendingNativeResponseCall call, String message) {
        rejectInvocation(call, new DubboConsumerException(message));
    }

    void rejected(PendingCall call, Throwable error) {
        RuntimeException failure = error instanceof RuntimeException runtime
                ? runtime
                : new DubboConsumerException("Native Dubbo async invocation failed", error);
        rejectInvocation(call, failure);
    }

    void rejected(PendingNativeResponseCall call, Throwable error) {
        RuntimeException failure = error instanceof RuntimeException runtime
                ? runtime
                : new DubboConsumerException("Native Dubbo async invocation failed", error);
        rejectInvocation(call, failure);
    }

    private void rejectInvocation(PendingInvoke<?> call, RuntimeException failure) {
        if (removeExact(call)) {
            call.future().completeExceptionally(failure);
        }
    }

    @SuppressWarnings("unchecked")
    void complete(long callbackId, byte[] responseBody, String errorMessage) {
        PendingInvoke<?> invocation = removeById(callbackId);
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
        PendingInvoke<?> invocation = removeById(callbackId);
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
        if (activeCount.get() == 0) {
            return;
        }
        for (int i = 0; i < SLOT_CAPACITY; i++) {
            PendingInvoke<?> invocation = slots.get(i);
            if (invocation != null && invocation.clientId() == clientId
                    && slots.compareAndSet(i, invocation, null)) {
                activeCount.decrementAndGet();
                invocation.future().completeExceptionally(error);
            }
        }
        if (overflowCount.get() > 0) {
            for (var entry : overflow.entrySet()) {
                PendingInvoke<?> invocation = entry.getValue();
                if (invocation.clientId() == clientId && overflow.remove(entry.getKey(), invocation)) {
                    overflowCount.decrementAndGet();
                    activeCount.decrementAndGet();
                    invocation.future().completeExceptionally(error);
                }
            }
        }
    }

    int size() {
        return activeCount.get();
    }

    private PendingInvoke<?> removeById(long callbackId) {
        int slot = slotIndex(callbackId);
        PendingInvoke<?> candidate = slots.get(slot);
        if (candidate != null && candidate.callbackId() == callbackId
                && slots.compareAndSet(slot, candidate, null)) {
            activeCount.decrementAndGet();
            return candidate;
        }
        if (overflowCount.get() > 0) {
            PendingInvoke<?> removed = overflow.remove(callbackId);
            if (removed != null) {
                overflowCount.decrementAndGet();
                activeCount.decrementAndGet();
                return removed;
            }
        }
        return null;
    }

    private boolean removeExact(PendingInvoke<?> invocation) {
        int slot = invocation.slotIndex;
        if (slot >= 0) {
            if (slots.compareAndSet(slot, invocation, null)) {
                activeCount.decrementAndGet();
                return true;
            }
            return false;
        }
        if (overflow.remove(invocation.callbackId(), invocation)) {
            overflowCount.decrementAndGet();
            activeCount.decrementAndGet();
            return true;
        }
        return false;
    }

    private static int slotIndex(long callbackId) {
        return (int) callbackId & SLOT_MASK;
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
        private int slotIndex;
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
