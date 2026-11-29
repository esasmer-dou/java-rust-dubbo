package com.reactor.rust.dubbo.internal.nativeclient;

import com.alibaba.com.caucho.hessian.io.Hessian2Output;
import java.io.ByteArrayOutputStream;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class NativeDubboCodecLifecycleTest {
    @Test
    void sharedFactoryLivesWithPlansNotTheProcessCache() throws Exception {
        var method = method(getClass().getClassLoader(), String.class);
        var first = NativeDubboCodec.serializerFactory(method);
        var second = NativeDubboCodec.serializerFactory(method);
        assertSame(first, second);
        Object scoped = plan(getClass().getClassLoader(), String.class);
        System.gc();
        assertSame(first, NativeDubboCodec.serializerFactory(method));
        assertArrayEquals(NativeDubboCodec.encodeRequest(method, new Object[]{"\u0130pek"}, 800),
                LegacyCodecSupport.encodeRequest(scoped, new Object[]{"\u0130pek"}, 800));
        try (var borrowed = LegacyCodecSupport.borrowRequest(scoped, new Object[]{"x"}, 800)) {
            assertTrue(borrowed.length() > 0);
        }
    }

    @Test
    void livePlanKeepsItsFactoryAfterWeakHintCollection() throws Exception {
        var live = livePlan();
        for (int i = 0; i < 3; i++) System.gc();
        assertNotNull(live.factory.get(), "A live call plan must own its serializer metadata");
        assertTrue(LegacyCodecSupport.encodeRequest(live.plan, new Object[]{"x"}, 800).length > 0);
        java.lang.ref.Reference.reachabilityFence(live.plan);
    }

    private static LivePlan livePlan() {
        ClassLoader loader = new PayloadLoader();
        Object scoped = plan(loader, String.class);
        return new LivePlan(scoped, new WeakReference<>(NativeDubboCodec.serializerFactory(method(loader, String.class))));
    }

    private record LivePlan(Object plan, WeakReference<?> factory) {}

    @Test
    void scopedAndCompatibilityPlansReleaseRetiredApplicationLoaders() throws Exception {
        List<WeakReference<?>> references = new ArrayList<>();
        for (int i = 0; i < 12; i++) references.addAll(exerciseRetiredLoader(i % 2 == 0));
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        do {
            System.gc();
            if (references.stream().allMatch(ref -> ref.get() == null)) return;
            Thread.sleep(25);
        } while (System.nanoTime() < deadline);
        assertEquals(0L, references.stream().filter(ref -> ref.get() != null).count(),
                "Retired loader, payload class and factory must unload after all call plans are dropped");
    }

    private static List<WeakReference<?>> exerciseRetiredLoader(boolean scoped) throws Exception {
        ClassLoader loader = new PayloadLoader();
        Class<?> type = loader.loadClass(CodecLoaderPayload.class.getName());
        Object value = type.getConstructor(String.class).newInstance("\u0130pek \u015eahin");
        var method = method(loader, type);
        var factory = NativeDubboCodec.serializerFactory(method);
        Object plan = scoped ? plan(loader, type) : method;
        byte[] request = LegacyCodecSupport.encodeRequest(plan, new Object[]{value}, 800);
        assertTrue(request.length > 0);
        try (var borrowed = LegacyCodecSupport.borrowRequest(plan, new Object[]{value}, 800)) {
            assertArrayEquals(request, java.util.Arrays.copyOf(borrowed.bytes(), borrowed.length()));
        }
        var bytes = new ByteArrayOutputStream();
        var out = new Hessian2Output(bytes);
        out.setSerializerFactory(factory);
        out.writeInt(1); out.writeObject(value); out.flush(); out.free(); out.setSerializerFactory(null);
        Object result = LegacyCodecSupport.decodeResponse(bytes.toByteArray(), plan);
        assertSame(type, result.getClass());
        assertEquals(value, result);
        return List.of(new WeakReference<>(loader), new WeakReference<>(type), new WeakReference<>(factory));
    }

    private static Object plan(ClassLoader loader, Class<?> type) {
        return LegacyCodecSupport.newPlan("example.Lifecycle", null, "1", "echo", type,
                new Class<?>[]{type}, "L" + type.getName().replace('.', '/') + ";", loader);
    }

    private static NativeDubboCodec.MethodPlan method(ClassLoader loader, Class<?> type) {
        return new NativeDubboCodec.MethodPlan("example.Lifecycle", null, "1", "echo", type,
                new Class<?>[]{type}, "L" + type.getName().replace('.', '/') + ";", loader);
    }

    private static final class PayloadLoader extends ClassLoader {
        PayloadLoader() { super(NativeDubboCodecLifecycleTest.class.getClassLoader()); }
        @Override protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.equals(CodecLoaderPayload.class.getName())) return super.loadClass(name, resolve);
            synchronized (getClassLoadingLock(name)) {
                Class<?> type = findLoadedClass(name);
                if (type == null) {
                    try (var input = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                        byte[] bytes = java.util.Objects.requireNonNull(input).readAllBytes();
                        type = defineClass(name, bytes, 0, bytes.length);
                    } catch (java.io.IOException failure) { throw new ClassNotFoundException(name, failure); }
                }
                if (resolve) resolveClass(type);
                return type;
            }
        }
    }
}
