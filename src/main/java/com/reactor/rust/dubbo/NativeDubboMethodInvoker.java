package com.reactor.rust.dubbo;

import com.reactor.rust.dubbo.internal.nativeclient.LegacyCodecSupport;
import com.reactor.rust.dubbo.internal.nativeclient.LegacyDecodeExecutor;
import com.reactor.rust.dubbo.internal.nativeclient.NativeDubboDescriptor;

import java.lang.reflect.Method;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

public final class NativeDubboMethodInvoker<R> {

    private static final String DEFAULT_DUBBO_VERSION = "0.0.0";
    private static final Object[] EMPTY_ARGS = new Object[0];

    private final int clientId;
    private final int timeoutMs;
    private final String serviceName;
    private final String group;
    private final String version;
    private final String methodName;
    private final Class<R> returnType;
    private final Class<?>[] parameterTypes;
    private final String parameterTypesDesc;
    private final ClassLoader codecClassLoader;
    private final Executor sharedLegacyDecodeExecutor;
    private final int legacyDecodeWorkers;
    private final int legacyDecodeQueueCapacity;
    private final boolean nativeByteArrayNoArgs;
    private final boolean nativeByteArrayArg;
    private final boolean nativeLongByteArrayArgs;
    private final Supplier<NativeDubboMethodInvoker<R>> delegateSupplier;
    private volatile NativeDubboMethodInvoker<R> delegate;
    private volatile Object legacyPlan;
    private volatile byte[] precomputedNoArgRequestBody;
    private volatile LegacyDecodeExecutor ownedLegacyDecodeExecutor;
    private volatile CompiledSchema nativeJsonSchema;
    private volatile CompiledRequestPlan nativeRequestPlan;
    private volatile int methodTemplateId;
    private record CompiledSchema(String text, int id) {}
    private record CompiledRequestPlan(String input, String output, int id) {}

    public NativeDubboMethodInvoker(
            int clientId,
            DubboConsumerConfig config,
            DubboReferenceSpec<?> spec,
            Method method,
            Class<R> returnType) {
        this(clientId, config, spec, method, returnType, null);
    }

    public NativeDubboMethodInvoker(
            int clientId,
            DubboConsumerConfig config,
            DubboReferenceSpec<?> spec,
            Method method,
            Class<R> returnType,
            Executor sharedLegacyDecodeExecutor) {
        this.clientId = clientId;
        this.timeoutMs = valueOrDefault(spec.timeoutMs(), config.timeoutMs());
        this.serviceName = spec.serviceInterface().getName();
        this.group = spec.group();
        this.version = defaultVersion(spec.version());
        this.methodName = method.getName();
        this.returnType = Objects.requireNonNull(returnType, "returnType");
        this.parameterTypes = method.getParameterTypes();
        this.parameterTypesDesc = NativeDubboDescriptor.parameterTypesDesc(parameterTypes);
        this.codecClassLoader = codecClassLoader(spec, method, returnType);
        this.legacyDecodeWorkers = config.nativeAsyncWorkers();
        this.legacyDecodeQueueCapacity = config.nativeAsyncQueueCapacity();
        this.sharedLegacyDecodeExecutor = sharedLegacyDecodeExecutor;
        this.nativeByteArrayNoArgs = this.returnType == byte[].class && this.parameterTypes.length == 0;
        this.nativeByteArrayArg = this.returnType == byte[].class
                && this.parameterTypes.length == 1
                && this.parameterTypes[0] == byte[].class;
        this.nativeLongByteArrayArgs = this.returnType == byte[].class
                && this.parameterTypes.length == 2
                && this.parameterTypes[0] == long.class
                && this.parameterTypes[1] == byte[].class;
        this.delegateSupplier = null;
    }

    private NativeDubboMethodInvoker(Supplier<NativeDubboMethodInvoker<R>> delegateSupplier) {
        this.clientId = 0;
        this.timeoutMs = 0;
        this.serviceName = "";
        this.group = null;
        this.version = null;
        this.methodName = "";
        this.returnType = null;
        this.parameterTypes = new Class<?>[0];
        this.parameterTypesDesc = "";
        this.codecClassLoader = null;
        this.legacyDecodeWorkers = 0;
        this.legacyDecodeQueueCapacity = 0;
        this.sharedLegacyDecodeExecutor = null;
        this.nativeByteArrayNoArgs = false;
        this.nativeByteArrayArg = false;
        this.nativeLongByteArrayArgs = false;
        this.delegateSupplier = Objects.requireNonNull(delegateSupplier, "delegateSupplier");
    }

    static <R> NativeDubboMethodInvoker<R> lazy(Supplier<NativeDubboMethodInvoker<R>> delegateSupplier) {
        return new NativeDubboMethodInvoker<>(delegateSupplier);
    }

    public R invoke() {
        return invokeWithArgs(EMPTY_ARGS);
    }

    public R invoke(Object arg0) {
        return invokeWithArgs(new Object[] {arg0});
    }

    public R invoke(Object... args) {
        return invokeWithArgs(args == null ? EMPTY_ARGS : args);
    }

    public CompletableFuture<R> invokeAsync() {
        return invokeAsyncWithArgs(EMPTY_ARGS);
    }

    public CompletableFuture<R> invokeAsync(Object arg0) {
        return invokeAsyncWithArgs(new Object[] {arg0});
    }

    public CompletableFuture<R> invokeAsync(Object... args) {
        return invokeAsyncWithArgs(args == null ? EMPTY_ARGS : args);
    }

    public CompletableFuture<NativeResponseHandle> invokeNativeJsonResponseAsync() {
        if (delegateSupplier != null) {
            return delegate().invokeNativeJsonResponseAsync();
        }
        if (!nativeByteArrayNoArgs) {
            return CompletableFuture.failedFuture(new DubboConsumerException(
                    "Native JSON response handle is supported only for no-arg byte[] Dubbo methods"));
        }
        int tid = resolveMethodTemplateId("");
        if (tid > 0) {
            return NativeDubboBridge.invokeTemplateNoArgsNativeJsonAsync(clientId, tid, timeoutMs);
        }
        return NativeDubboBridge.invokeByteArrayNoArgsNativeJsonAsync(
                clientId,
                serviceName,
                group,
                version,
                methodName,
                timeoutMs);
    }

    public CompletableFuture<NativeResponseHandle> invokeNativeJsonResponseAsync(byte[] arg0) {
        if (delegateSupplier != null) {
            return delegate().invokeNativeJsonResponseAsync(arg0);
        }
        if (!nativeByteArrayArg) {
            return CompletableFuture.failedFuture(new DubboConsumerException(
                    "Native JSON response handle with byte[] arg is supported only for byte[] -> byte[] Dubbo methods"));
        }
        int tid = resolveMethodTemplateId("[B");
        if (tid > 0) {
            return NativeDubboBridge.invokeTemplateByteArrayArgNativeJsonAsync(clientId, tid, arg0, timeoutMs);
        }
        return NativeDubboBridge.invokeByteArrayArgNativeJsonAsync(
                clientId,
                serviceName,
                group,
                version,
                methodName,
                arg0,
                timeoutMs);
    }

    public CompletableFuture<NativeResponseHandle> invokeNativeJsonResponseAsync(long arg0, byte[] arg1) {
        if (delegateSupplier != null) {
            return delegate().invokeNativeJsonResponseAsync(arg0, arg1);
        }
        if (!nativeLongByteArrayArgs) {
            return CompletableFuture.failedFuture(new DubboConsumerException(
                    "Native JSON response handle with long, byte[] args is supported only for long, byte[] -> byte[] Dubbo methods"));
        }
        int tid = resolveMethodTemplateId("J[B");
        if (tid > 0) {
            return NativeDubboBridge.invokeTemplateLongByteArrayArgsNativeJsonAsync(
                    clientId, tid, arg0, arg1, timeoutMs);
        }
        return NativeDubboBridge.invokeLongByteArrayArgsNativeJsonAsync(
                clientId,
                serviceName,
                group,
                version,
                methodName,
                arg0,
                arg1,
                timeoutMs);
    }

    public CompletableFuture<NativeResponseHandle> invokeNativeJsonResponseAsync(int arg0) {
        if (delegateSupplier != null) return delegate().invokeNativeJsonResponseAsync(arg0);
        return invokePrimitiveNativeJson(int.class, 1, arg0);
    }

    public CompletableFuture<NativeResponseHandle> invokeNativeJsonResponseAsync(long arg0) {
        if (delegateSupplier != null) return delegate().invokeNativeJsonResponseAsync(arg0);
        return invokePrimitiveNativeJson(long.class, 2, arg0);
    }

    public CompletableFuture<NativeResponseHandle> invokeNativeJsonResponseAsync(boolean arg0) {
        if (delegateSupplier != null) return delegate().invokeNativeJsonResponseAsync(arg0);
        return invokePrimitiveNativeJson(boolean.class, 3, arg0 ? 1 : 0);
    }

    private CompletableFuture<NativeResponseHandle> invokePrimitiveNativeJson(Class<?> type, int kind, long value) {
        if (returnType != byte[].class || parameterTypes.length != 1 || parameterTypes[0] != type) {
            return CompletableFuture.failedFuture(new DubboConsumerException(
                    "Native JSON response handle requires the exact declared " + type.getName() + " -> byte[] shape"));
        }
        String descriptor = kind == 1 ? "I" : (kind == 2 ? "J" : "Z");
        int tid = resolveMethodTemplateId(descriptor);
        if (tid > 0) {
            return NativeDubboBridge.invokeTemplatePrimitiveArgNativeJsonAsync(
                    clientId, tid, kind, value, timeoutMs);
        }
        return NativeDubboBridge.invokePrimitiveArgNativeJsonAsync(
                clientId, serviceName, group, version, methodName, kind, value, timeoutMs);
    }

    private int resolveMethodTemplateId(String descriptor) {
        int current = methodTemplateId;
        if (current != 0) {
            return current;
        }
        synchronized (this) {
            current = methodTemplateId;
            if (current == 0) {
                int registered = NativeDubboBridge.tryRegisterMethodTemplate(
                        clientId, serviceName, group, version, methodName, descriptor, timeoutMs);
                current = registered > 0 ? registered : -1;
                methodTemplateId = current;
            }
            return current;
        }
    }

    private R invokeWithArgs(Object[] args) {
        if (delegateSupplier != null) {
            return delegate().invokeWithArgs(args);
        }
        validateArgs(args);
        if (nativeByteArrayNoArgs) {
            return NativeDubboBridge.invokeByteArrayNoArgs(
                    clientId,
                    serviceName,
                    group,
                    version,
                    methodName,
                    timeoutMs);
        }
        Object plan = legacyPlan();
        byte[] requestBody = requestBody(plan, args);
        byte[] responseBody = NativeDubboBridge.invoke(clientId, requestBody, timeoutMs);
        return LegacyCodecSupport.decodeResponse(responseBody, plan);
    }

    private CompletableFuture<R> invokeAsyncWithArgs(Object[] args) {
        if (delegateSupplier != null) {
            return delegate().invokeAsyncWithArgs(args);
        }
        validateArgs(args);
        if (nativeByteArrayNoArgs) {
            @SuppressWarnings("unchecked")
            CompletableFuture<R> future = (CompletableFuture<R>) NativeDubboBridge.invokeByteArrayNoArgsAsync(
                    clientId,
                    serviceName,
                    group,
                    version,
                    methodName,
                    timeoutMs);
            return future;
        }
        Object plan = legacyPlan();
        CompletableFuture<byte[]> response;
        if (args.length == 0) {
            response = NativeDubboBridge.invokeAsync(clientId, requestBody(plan, args), timeoutMs);
        } else {
            try (var request = LegacyCodecSupport.borrowRequest(plan, args, timeoutMs)) {
                response = NativeDubboBridge.invokeRangeAsync(clientId, request.bytes(), request.length(), timeoutMs);
            }
        }
        return response
                .thenApplyAsync(
                        new LegacyResponseDecoder<R>(plan),
                        legacyDecodeExecutor());
    }

    private static final class LegacyResponseDecoder<R> implements java.util.function.Function<byte[], R> {
        private final Object plan;

        private LegacyResponseDecoder(Object plan) {
            this.plan = plan;
        }

        @Override
        public R apply(byte[] responseBody) {
            return LegacyCodecSupport.decodeResponse(responseBody, plan);
        }
    }

    /** Generated closed schema only. No Java response graph is materialized on this explicit HTTP path. */
    public CompletableFuture<NativeResponseHandle> invokeNativeTypedJsonResponseAsync(String schema, Object... args) {
        if (delegateSupplier != null) return delegate().invokeNativeTypedJsonResponseAsync(schema, args);
        Object[] actual = args == null ? EMPTY_ARGS : args;
        validateArgs(actual);
        CompiledSchema compiled = nativeJsonSchema;
        if (compiled == null) {
            synchronized (this) {
                compiled = nativeJsonSchema;
                if (compiled == null) {
                    compiled = new CompiledSchema(schema, NativeDubboBridge.registerJsonSchema(clientId, schema));
                    nativeJsonSchema = compiled;
                }
            }
        }
        if (!compiled.text().equals(schema)) throw new IllegalArgumentException("Native JSON schema cannot change for a method plan");
        if (actual.length == 0) {
            byte[] bytes = zeroArgNativeRequestBody();
            return NativeDubboBridge.invokeSchemaAsync(clientId, bytes, bytes.length, timeoutMs, compiled.id());
        }
        Object plan = legacyPlan();
        try (var request = LegacyCodecSupport.borrowRequest(plan, actual, timeoutMs)) {
            return NativeDubboBridge.invokeSchemaAsync(clientId, request.bytes(), request.length(), timeoutMs, compiled.id());
        }
    }

    private volatile byte[] cachedZeroArgNativeBody;

    /** Pure-Java Hessian2 0-arg Dubbo 2.0.2 request encoder avoiding hessian-lite SerializerFactory on native-static. */
    private byte[] zeroArgNativeRequestBody() {
        byte[] body = cachedZeroArgNativeBody;
        if (body != null) return body;
        synchronized (this) {
            body = cachedZeroArgNativeBody;
            if (body != null) return body;
            java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream(192);
            writeHessianString(out, "2.0.2");
            writeHessianString(out, serviceName);
            writeHessianString(out, version);
            writeHessianString(out, methodName);
            writeHessianString(out, parameterTypesDesc);
            out.write('H');
            writeHessianMapEntry(out, "interface", serviceName);
            writeHessianMapEntry(out, "path", serviceName);
            writeHessianMapEntry(out, "side", "consumer");
            writeHessianMapEntry(out, "timeout", Integer.toString(timeoutMs));
            writeHessianMapEntry(out, "dubbo", "2.0.2");
            if (group != null) writeHessianMapEntry(out, "group", group);
            if (version != null) writeHessianMapEntry(out, "version", version);
            out.write('Z');
            body = out.toByteArray();
            cachedZeroArgNativeBody = body;
            return body;
        }
    }

    private static void writeHessianMapEntry(java.io.ByteArrayOutputStream out, String key, String value) {
        writeHessianString(out, key);
        writeHessianString(out, value);
    }

    private static void writeHessianString(java.io.ByteArrayOutputStream out, String value) {
        if (value == null) {
            out.write('N');
            return;
        }
        int len = value.length();
        int offset = 0;
        while (len > 0x8000) {
            int chunk = 0x8000;
            char tail = value.charAt(offset + chunk - 1);
            if (Character.isHighSurrogate(tail)) chunk--;
            out.write('R');
            out.write((chunk >> 8) & 0xFF);
            out.write(chunk & 0xFF);
            writeHessianUtf8Chars(out, value, offset, chunk);
            offset += chunk;
            len -= chunk;
        }
        if (len <= 31) {
            out.write(len);
        } else if (len < 1024) {
            out.write(0x30 + (len >> 8));
            out.write(len & 0xFF);
        } else {
            out.write('S');
            out.write((len >> 8) & 0xFF);
            out.write(len & 0xFF);
        }
        writeHessianUtf8Chars(out, value, offset, len);
    }

    private static void writeHessianUtf8Chars(java.io.ByteArrayOutputStream out, String value, int offset, int len) {
        int end = offset + len;
        for (int i = offset; i < end; i++) {
            char ch = value.charAt(i);
            if (ch < 0x80) {
                out.write(ch);
            } else if (ch < 0x800) {
                out.write(0xC0 | (ch >> 6));
                out.write(0x80 | (ch & 0x3F));
            } else {
                out.write(0xE0 | (ch >> 12));
                out.write(0x80 | ((ch >> 6) & 0x3F));
                out.write(0x80 | (ch & 0x3F));
            }
        }
    }

    /** The JNI call owns a copy of the live range before the generated writer lease closes. */
    public CompletableFuture<NativeResponseHandle> invokeNativeEncodedJsonResponseAsync(
            String requestSchema, String responseSchema, NativeRequestWriter request) {
        if (delegateSupplier != null) return delegate().invokeNativeEncodedJsonResponseAsync(requestSchema, responseSchema, request);
        CompiledRequestPlan plan = nativeRequestPlan;
        if (plan == null) plan = compileRequestPlan(requestSchema, responseSchema);
        if (!plan.input().equals(requestSchema) || !plan.output().equals(responseSchema)) {
            throw new IllegalArgumentException("Native request/response schema cannot change for a method plan");
        }
        return NativeDubboBridge.invokePreparedAsync(clientId, plan.id(), request, timeoutMs);
    }

    private synchronized CompiledRequestPlan compileRequestPlan(String input, String output) {
        CompiledRequestPlan plan = nativeRequestPlan;
        if (plan == null) {
            int inputId = NativeDubboBridge.registerJsonSchema(clientId, input);
            int outputId = output.isEmpty() ? 0 : NativeDubboBridge.registerJsonSchema(clientId, output);
            int id = NativeDubboBridge.registerRequestPlan(clientId, serviceName, group, version,
                    methodName, parameterTypesDesc, timeoutMs, inputId, outputId);
            nativeRequestPlan = plan = new CompiledRequestPlan(input, output, id);
        }
        return plan;
    }

    private Executor legacyDecodeExecutor() {
        Executor shared = sharedLegacyDecodeExecutor;
        if (shared != null) {
            return shared;
        }
        LegacyDecodeExecutor current = ownedLegacyDecodeExecutor;
        if (current == null) {
            synchronized (this) {
                current = ownedLegacyDecodeExecutor;
                if (current == null) {
                    current = LegacyDecodeExecutor.forLimits(
                            legacyDecodeWorkers,
                            legacyDecodeQueueCapacity);
                    ownedLegacyDecodeExecutor = current;
                }
            }
        }
        return current;
    }

    private NativeDubboMethodInvoker<R> delegate() {
        NativeDubboMethodInvoker<R> current = delegate;
        if (current == null) {
            synchronized (this) {
                current = delegate;
                if (current == null) {
                    current = delegateSupplier.get();
                    delegate = current;
                }
            }
        }
        return current;
    }

    private void validateArgs(Object[] args) {
        if (args.length != parameterTypes.length) {
            throw new IllegalArgumentException("Expected " + parameterTypes.length + " arguments for "
                    + serviceName + "." + methodName + " but got " + args.length);
        }
    }

    private byte[] requestBody(Object plan, Object[] args) {
        if (args.length != 0) {
            return LegacyCodecSupport.encodeRequest(plan, args, timeoutMs);
        }
        byte[] current = precomputedNoArgRequestBody;
        if (current == null) {
            current = LegacyCodecSupport.encodeRequest(plan, EMPTY_ARGS, timeoutMs);
            precomputedNoArgRequestBody = current;
        }
        return current;
    }

    private Object legacyPlan() {
        Object current = legacyPlan;
        if (current == null) {
            current = LegacyCodecSupport.newPlan(
                    serviceName,
                    group,
                    version,
                    methodName,
                    returnType,
                    parameterTypes,
                    parameterTypesDesc,
                    codecClassLoader);
            legacyPlan = current;
        }
        return current;
    }

    private static ClassLoader codecClassLoader(
            DubboReferenceSpec<?> spec,
            Method method,
            Class<?> returnType
    ) {
        ClassLoader loader = method.getDeclaringClass().getClassLoader();
        if (loader == null) {
            loader = spec.serviceInterface().getClassLoader();
        }
        if (loader == null) {
            loader = returnType.getClassLoader();
        }
        if (loader == null) {
            loader = NativeDubboMethodInvoker.class.getClassLoader();
        }
        if (loader == null) {
            loader = ClassLoader.getSystemClassLoader();
        }
        return loader;
    }

    private static int valueOrDefault(Integer value, int defaultValue) {
        return value == null ? defaultValue : value;
    }

    private static String defaultVersion(String value) {
        return value == null || value.isBlank() ? DEFAULT_DUBBO_VERSION : value;
    }
}
