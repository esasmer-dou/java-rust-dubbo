package com.reactor.rust.dubbo;

import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PendingNativeDubboInvocationsTest {

    @Test
    void pendingCallIsTheUserFutureWithoutAnExtraWrapper() {
        var pending = new PendingNativeDubboInvocations();
        var bytes = pending.begin(1);
        var response = pending.beginNativeResponse(1);
        org.junit.jupiter.api.Assertions.assertSame(bytes, bytes.future());
        org.junit.jupiter.api.Assertions.assertSame(response, response.future());
        pending.closeClient(1, new IllegalStateException("closed"));
        org.junit.jupiter.api.Assertions.assertTrue(bytes.isCompletedExceptionally());
        org.junit.jupiter.api.Assertions.assertTrue(response.isCompletedExceptionally());
        assertEquals(0, pending.size());
    }

    @Test void nativeResponseOwnershipIsRejectedAfterCancellationExpiryAndClientClose() {
        var pending = new PendingNativeDubboInvocations();
        var cancelled = pending.beginNativeResponse(1);
        cancelled.future().cancel(false);
        org.junit.jupiter.api.Assertions.assertFalse(pending.completeNativeResponse(
                cancelled.callbackId(), 40, 200, "application/json", "", null));
        var expired = pending.beginNativeResponse(1);
        pending.accepted(expired, 1);
        pending.expirePending(System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(2));
        org.junit.jupiter.api.Assertions.assertFalse(pending.completeNativeResponse(
                expired.callbackId(), 41, 200, "application/json", "", null));
        var closed = pending.beginNativeResponse(2);
        pending.closeClient(2, new DubboConsumerException("closed"));
        org.junit.jupiter.api.Assertions.assertFalse(pending.completeNativeResponse(
                closed.callbackId(), 42, 200, "application/json", "", null));
        assertEquals(0, pending.size());
    }

    @Test
    void oneGuardCoversManyCallsAndNeverExpiresBeforeDeadline() {
        var pending = new PendingNativeDubboInvocations();
        pending.openClient(7);
        pending.primeGuard();
        var calls = new java.util.ArrayList<PendingNativeDubboInvocations.PendingCall>();
        long before = System.nanoTime();
        for (int i = 0; i < 128; i++) {
            var call = pending.begin(7);
            pending.accepted(call, 60_000);
            calls.add(call);
        }
        pending.expirePending(before);
        assertEquals(128, pending.size());
        org.junit.jupiter.api.Assertions.assertTrue(pending.guardTasksForTest() < 128);
        pending.expirePending(System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(62));
        assertEquals(0, pending.size());
        for (var call : calls) {
            ExecutionException error = assertThrows(ExecutionException.class, () -> call.future().get());
            assertInstanceOf(java.util.concurrent.TimeoutException.class, error.getCause());
        }
        pending.closeClient(7, new DubboConsumerException("closed"));
    }

    @Test
    void guardStartsWithOpenClientAndStopsAfterLastClose() throws Exception {
        var pending = new PendingNativeDubboInvocations();
        pending.primeGuard();
        assertEquals(0, pending.guardTasksForTest());
        pending.openClient(1);
        pending.openClient(1);
        pending.openClient(2);
        assertEquals(1, pending.guardTasksForTest());
        pending.closeClient(1, new DubboConsumerException("closed"));
        var call = pending.begin(2);
        call.cancel(false);
        await(() -> pending.size() == 0);
        pending.closeClient(2, new DubboConsumerException("closed"));
        await(() -> !pending.guardActiveForTest());
        long tasks = pending.guardTasksForTest();
        Thread.sleep(100);
        assertEquals(tasks, pending.guardTasksForTest());
        pending.openClient(3);
        assertEquals(tasks + 1, pending.guardTasksForTest());
        pending.closeClient(3, new DubboConsumerException("closed"));
    }

    @Test
    void defaultAsyncClientCollectsLostCallbackWithoutConfigurationOrSubmissionScheduling() throws Exception {
        var pending = new PendingNativeDubboInvocations();
        pending.openClient(1);
        assertEquals(1, pending.guardTasksForTest());
        var call = pending.begin(1);
        pending.accepted(call, 1);
        await(call::isDone);
        ExecutionException error = assertThrows(ExecutionException.class, call::get);
        assertInstanceOf(java.util.concurrent.TimeoutException.class, error.getCause());
        assertEquals(0, pending.size());
        pending.closeClient(1, new DubboConsumerException("closed"));
    }

    private static void await(java.util.function.BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(5);
        org.junit.jupiter.api.Assertions.assertTrue(condition.getAsBoolean());
    }

    @Test
    void cancellationAndExternalCompletionAreCollectedWithoutCallback() {
        var pending = new PendingNativeDubboInvocations();
        var cancelled = pending.begin(1);
        var externallyCompleted = pending.begin(2);
        pending.accepted(cancelled, 60_000);
        pending.accepted(externallyCompleted, 60_000);
        cancelled.future().cancel(false);
        externallyCompleted.future().complete(new byte[]{3});
        pending.expirePending(System.nanoTime());
        assertEquals(0, pending.size());
    }

    @Test
    void completionBeforeAcceptanceNeedsNoGuardTask() {
        var pending = new PendingNativeDubboInvocations();
        var call = pending.begin(1);
        pending.complete(call.callbackId(), new byte[]{9}, null);
        pending.accepted(call, 1000);
        assertEquals(0, pending.size());
        assertEquals(0, pending.guardTasksForTest());
    }

    @Test
    void nativeCompletionBeforeAcceptanceNeedsNoGuardTask() {
        var pending = new PendingNativeDubboInvocations();
        var call = pending.beginNativeResponse(1);
        pending.completeNativeResponse(call.callbackId(), 9, 200, "application/json", "", null);
        pending.accepted(call, 1000);
        assertEquals(0, pending.size());
        assertEquals(0, pending.guardTasksForTest());
    }

    @Test
    void cancellationBeforeAcceptanceIsRemovedWithoutStartingGuard() {
        var pending = new PendingNativeDubboInvocations();
        var bytes = pending.begin(1);
        var response = pending.beginNativeResponse(1);
        bytes.cancel(false);
        response.cancel(false);
        pending.accepted(bytes, 1000);
        pending.accepted(response, 1000);
        assertEquals(0, pending.size());
        assertEquals(0, pending.guardTasksForTest());
    }

    @Test
    void completeRemovesPendingAndCompletesFuture() throws Exception {
        PendingNativeDubboInvocations pending = new PendingNativeDubboInvocations();
        PendingNativeDubboInvocations.PendingCall call = pending.begin(7);

        pending.complete(call.callbackId(), new byte[] {1, 2, 3}, null);

        assertArrayEquals(new byte[] {1, 2, 3}, call.future().get());
        assertEquals(0, pending.size());
    }

    @Test
    void rejectedRemovesPendingAndFailsFuture() {
        PendingNativeDubboInvocations pending = new PendingNativeDubboInvocations();
        PendingNativeDubboInvocations.PendingCall call = pending.begin(7);

        pending.rejected(call, "queue rejected");

        ExecutionException error = assertThrows(ExecutionException.class, () -> call.future().get());
        assertInstanceOf(DubboConsumerException.class, error.getCause());
        assertEquals(0, pending.size());
    }

    @Test
    void rejectedWithOriginalFailureRemovesPendingAndPreservesCause() {
        PendingNativeDubboInvocations pending = new PendingNativeDubboInvocations();
        PendingNativeDubboInvocations.PendingCall call = pending.begin(7);
        IllegalStateException failure = new IllegalStateException("native submission failed");

        pending.rejected(call, failure);

        ExecutionException error = assertThrows(ExecutionException.class, () -> call.future().get());
        assertEquals(failure, error.getCause());
        assertEquals(0, pending.size());
    }

    @Test
    void completeNativeResponseRemovesPendingAndCompletesFuture() throws Exception {
        PendingNativeDubboInvocations pending = new PendingNativeDubboInvocations();
        PendingNativeDubboInvocations.PendingNativeResponseCall call = pending.beginNativeResponse(7);

        pending.completeNativeResponse(
                call.callbackId(),
                42,
                201,
                "application/json; charset=utf-8",
                "",
                null);

        NativeResponseHandle handle = call.future().get();
        assertEquals(42, handle.nativeId());
        assertEquals(201, handle.statusCode());
        assertEquals("application/json; charset=utf-8", handle.contentType());
        assertEquals(0, pending.size());
    }

    @Test
    void invalidNativeResponseHandleFailsFuture() {
        PendingNativeDubboInvocations pending = new PendingNativeDubboInvocations();
        PendingNativeDubboInvocations.PendingNativeResponseCall call = pending.beginNativeResponse(7);

        pending.completeNativeResponse(call.callbackId(), 0, 0, "", "", null);

        ExecutionException error = assertThrows(ExecutionException.class, () -> call.future().get());
        assertInstanceOf(DubboConsumerException.class, error.getCause());
        assertEquals(0, pending.size());
    }

    @Test
    void closeClientFailsOnlyMatchingClientCalls() {
        PendingNativeDubboInvocations pending = new PendingNativeDubboInvocations();
        PendingNativeDubboInvocations.PendingCall first = pending.begin(1);
        PendingNativeDubboInvocations.PendingNativeResponseCall second = pending.beginNativeResponse(2);

        pending.closeClient(1, new DubboConsumerException("closed"));

        ExecutionException error = assertThrows(ExecutionException.class, () -> first.future().get());
        assertInstanceOf(DubboConsumerException.class, error.getCause());
        assertEquals(1, pending.size());

        pending.completeNativeResponse(second.callbackId(), 9, 200, "application/json; charset=utf-8", "", null);
        assertEquals(0, pending.size());
    }

    @Test
    void overflowFallbackHandlesMoreThanSlotCapacityCallsCleanly() throws Exception {
        PendingNativeDubboInvocations pending = new PendingNativeDubboInvocations();
        int total = 2_100; // Exceeds 2048 direct slot capacity, forcing overflow map usage.
        var calls = new java.util.ArrayList<PendingNativeDubboInvocations.PendingCall>(total);
        for (int i = 0; i < total; i++) {
            var call = pending.begin(i % 2 == 0 ? 1 : 2);
            pending.accepted(call, 60_000);
            calls.add(call);
        }
        assertEquals(total, pending.size());

        // Complete first 1050 calls (both direct and overflow ids).
        for (int i = 0; i < 1_050; i++) {
            pending.complete(calls.get(i).callbackId(), new byte[]{(byte) i}, null);
        }
        assertEquals(total - 1_050, pending.size());
        assertArrayEquals(new byte[]{42}, calls.get(42).future().get());

        // Close client 1 (fails remaining even calls across both slots and overflow).
        pending.closeClient(1, new DubboConsumerException("client-1 closed"));
        // Expire all remaining client 2 calls across both slots and overflow.
        pending.expirePending(System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(65));
        assertEquals(0, pending.size());
        for (int i = 1_050; i < total; i++) {
            org.junit.jupiter.api.Assertions.assertTrue(calls.get(i).future().isCompletedExceptionally());
        }
    }

    @Test
    void idleGuardParksAndWakesOnNextCall() throws Exception {
        PendingNativeDubboInvocations pending = new PendingNativeDubboInvocations();
        pending.openClient(1);
        // With zero active calls, the guard must park at 0 Hz after its initial tick.
        await(() -> !pending.guardActiveForTest());
        long tasksWhileIdle = pending.guardTasksForTest();
        Thread.sleep(100);
        assertEquals(tasksWhileIdle, pending.guardTasksForTest());

        // Starting a live call must wake the guard automatically and collect lost callbacks.
        var call = pending.begin(1);
        pending.accepted(call, 1);
        await(call::isDone);
        ExecutionException error = assertThrows(ExecutionException.class, call::get);
        assertInstanceOf(java.util.concurrent.TimeoutException.class, error.getCause());
        assertEquals(0, pending.size());
        pending.closeClient(1, new DubboConsumerException("closed"));
    }
}
