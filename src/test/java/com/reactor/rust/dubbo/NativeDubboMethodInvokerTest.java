package com.reactor.rust.dubbo;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CompletionException;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class NativeDubboMethodInvokerTest {

    interface NullableService {
        byte[] one(byte[] value);
        byte[] two(long number, byte[] value);
        byte[] number(long value);
        byte[] count(int value);
        byte[] enabled(boolean value);
        byte[] boxed(Long value);
    }

    private NativeDubboMethodInvoker<byte[]> invoker(String name, Class<?>... parameters) throws Exception {
        return new NativeDubboMethodInvoker<>(0, DubboConsumerConfig.fromProperties(new Properties()),
                DubboReferenceSpec.of(NullableService.class), NullableService.class.getMethod(name, parameters), byte[].class);
    }

    @Test
    void absentAndInconsistentArgumentsFailBeforeNativeInvocation() throws Exception {
        var one = invoker("one", byte[].class);
        var two = invoker("two", long.class, byte[].class);
        assertThrows(IllegalArgumentException.class, one::invoke);
        assertThrows(IllegalArgumentException.class, () -> one.invoke((Object[]) null));
        assertThrows(IllegalArgumentException.class, () -> one.invoke(1L, new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> two.invoke((Object) null));
        assertThrows(IllegalArgumentException.class, two::invokeAsync);
        assertThrows(IllegalArgumentException.class, () -> two.invokeAsync((Object[]) null));
    }

    @Test
    void nativeJsonOverloadMustMatchTheDeclaredShapeBeforeInvocation() throws Exception {
        var one = invoker("one", byte[].class);
        var two = invoker("two", long.class, byte[].class);
        assertInstanceOf(DubboConsumerException.class,
                assertThrows(CompletionException.class, () -> one.invokeNativeJsonResponseAsync().join()).getCause());
        assertInstanceOf(DubboConsumerException.class,
                assertThrows(CompletionException.class, () -> one.invokeNativeJsonResponseAsync(1L, null).join()).getCause());
        assertInstanceOf(DubboConsumerException.class,
                assertThrows(CompletionException.class, () -> two.invokeNativeJsonResponseAsync((byte[]) null).join()).getCause());
        assertInstanceOf(DubboConsumerException.class,
                assertThrows(CompletionException.class, () -> two.invokeNativeJsonResponseAsync().join()).getCause());
    }

    @Test
    void primitiveNativeJsonNeverWidensNarrowsOrUnboxesTheDeclaredContract() throws Exception {
        for (var target : new NativeDubboMethodInvoker<?>[]{invoker("one", byte[].class),
                invoker("number", long.class), invoker("count", int.class),
                invoker("enabled", boolean.class), invoker("boxed", Long.class)}) {
            assertInstanceOf(DubboConsumerException.class,
                    assertThrows(CompletionException.class, () -> target.invokeNativeJsonResponseAsync().join()).getCause());
        }
        assertThrows(CompletionException.class, () -> invoker("number", long.class).invokeNativeJsonResponseAsync(1).join());
        assertThrows(CompletionException.class, () -> invoker("count", int.class).invokeNativeJsonResponseAsync(1L).join());
        assertThrows(CompletionException.class, () -> invoker("enabled", boolean.class).invokeNativeJsonResponseAsync(1).join());
        assertThrows(CompletionException.class, () -> invoker("boxed", Long.class).invokeNativeJsonResponseAsync(1L).join());
    }

    @Test
    void lazyInvokerDoesNotCreateDelegateUntilFirstInvocation() {
        AtomicInteger created = new AtomicInteger();
        NativeDubboMethodInvoker<byte[]> invoker = NativeDubboMethodInvoker.lazy(() -> {
            created.incrementAndGet();
            throw new DubboConsumerException("expected");
        });

        assertEquals(0, created.get());

        assertThrows(DubboConsumerException.class, invoker::invoke);
        assertEquals(1, created.get());
    }
}
