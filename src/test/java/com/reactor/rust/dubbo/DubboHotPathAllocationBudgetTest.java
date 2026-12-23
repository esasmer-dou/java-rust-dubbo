package com.reactor.rust.dubbo;

import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Per-request allocation budget gate (bytes/req) for plain Dubbo native request packing.
 */
class DubboHotPathAllocationBudgetTest {

    private static final boolean REQUIRE_FINE_ACCOUNTING =
            Boolean.getBoolean("reactor.test.require-fine-allocation");
    private static volatile Object controlSink;

    @Test
    void nativeRequestWriterBorrowWriteCloseStaysWithinBudget() {
        ThreadMXBean bean = requireQualifiedCounter();
        long tid = Thread.currentThread().threadId();

        for (int i = 0; i < 3_000; i++) {
            try (var writer = NativeRequestWriter.borrow()) {
                writer.value(i);
                writer.value(42L);
                writer.value("order-key");
            }
        }

        final int iterations = 10_000;
        long before = bean.getThreadAllocatedBytes(tid);
        long bytesWritten = 0;
        for (int i = 0; i < iterations; i++) {
            try (var writer = NativeRequestWriter.borrow()) {
                writer.value(i);
                writer.value(42L);
                writer.value("order-key");
                bytesWritten += writer.length();
            }
        }
        long allocated = bean.getThreadAllocatedBytes(tid) - before;
        double bytesPerReq = (double) allocated / iterations;
        System.out.printf(
                "Plain Dubbo writer allocation gate: iterations=%d allocatedBytes=%d bytesPerReq=%.2f budgetBytesPerReq=64.0%n",
                iterations, allocated, bytesPerReq);

        assertTrue(bytesWritten > 0);
        assertTrue(allocated >= 0 && allocated <= iterations * 64L,
                "Plain Dubbo NativeRequestWriter allocated " + bytesPerReq + " bytes/req (budget 64 bytes/req)");
    }

    private static ThreadMXBean requireQualifiedCounter() {
        var platform = ManagementFactory.getThreadMXBean();
        require(platform instanceof ThreadMXBean, "ThreadMXBean unavailable");
        ThreadMXBean bean = (ThreadMXBean) platform;
        require(bean.isThreadAllocatedMemorySupported(), "Thread allocation accounting unsupported");
        if (!bean.isThreadAllocatedMemoryEnabled()) {
            bean.setThreadAllocatedMemoryEnabled(true);
        }
        long tid = Thread.currentThread().threadId();
        Object[] escape = new Object[100];
        controlSink = escape;
        try {
            for (int w = 0; w < 10; w++) {
                for (int i = 0; i < escape.length; i++) escape[i] = new byte[32];
            }
            for (int b = 0; b < 6; b++) {
                long before = bean.getThreadAllocatedBytes(tid);
                for (int i = 0; i < escape.length; i++) escape[i] = new byte[32];
                long delta = bean.getThreadAllocatedBytes(tid) - before;
                require(delta >= 4_000 && delta <= 6_400,
                        "Fine allocation accounting unavailable (sample=" + delta + ")");
            }
        } finally {
            controlSink = null;
        }
        return bean;
    }

    private static void require(boolean condition, String message) {
        if (REQUIRE_FINE_ACCOUNTING) {
            assertTrue(condition, message);
        } else {
            assumeTrue(condition, message);
        }
    }
}
