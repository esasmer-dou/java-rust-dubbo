package com.reactor.rust.dubbo;

import java.util.concurrent.CompletableFuture;

public final class NativeDubboBridge {

    private static final int EXPECTED_DUBBO_NATIVE_ABI_VERSION = 7;
    private static final PendingNativeDubboInvocations PENDING = new PendingNativeDubboInvocations();
    private static AsyncConfig asyncConfig;

    private NativeDubboBridge() {}

    static {
        loadNativeLibrary();
        verifyNativeDubboAbi();
    }

    public static int createClient(int timeoutMs, int maxInflight, int maxResponseBytes, int maxConnectionsPerEndpoint) {
        return createClient(timeoutMs, maxInflight, maxResponseBytes, maxConnectionsPerEndpoint, maxConnectionsPerEndpoint);
    }

    public static int createClient(
            int timeoutMs,
            int maxInflight,
            int maxResponseBytes,
            int maxConnectionsPerEndpoint,
            int maxIdleConnectionsPerEndpoint) {
        return createClient(
                timeoutMs,
                maxInflight,
                maxResponseBytes,
                maxConnectionsPerEndpoint,
                maxIdleConnectionsPerEndpoint,
                DubboConsumerConfig.DEFAULT_NATIVE_IDLE_CONNECTION_TTL_MS);
    }

    public static int createClient(
            int timeoutMs,
            int maxInflight,
            int maxResponseBytes,
            int maxConnectionsPerEndpoint,
            int maxIdleConnectionsPerEndpoint,
            int idleConnectionTtlMs) {
        int id = nativeCreateClientWithIdlePolicy(
                timeoutMs,
                maxInflight,
                maxResponseBytes,
                maxConnectionsPerEndpoint,
                maxIdleConnectionsPerEndpoint,
                idleConnectionTtlMs);
        if (id <= 0) {
            throw new DubboConsumerException("Failed to create native Dubbo client");
        }
        PENDING.openClient(id);
        return id;
    }

    public static int updateProviders(int clientId, String providers) {
        return nativeUpdateProviders(clientId, providers == null ? "" : providers);
    }

    public static synchronized void configureAsync(int workers, int queueCapacity) {
        configureAsync(workers, queueCapacity, "blocking", 256 * 1024);
    }

    public static synchronized void configureAsync(int workers, int queueCapacity, String transport) {
        configureAsync(workers, queueCapacity, transport, 256 * 1024);
    }

    public static synchronized void configureAsync(
            int workers,
            int queueCapacity,
            String transport,
            int threadStackBytes) {
        AsyncConfig requested = new AsyncConfig(
                workers,
                queueCapacity,
                transport == null ? "blocking" : transport.trim().toLowerCase(java.util.Locale.ROOT),
                threadStackBytes);
        if (asyncConfig != null) {
            if (!asyncConfig.equals(requested)) {
                throw new DubboConsumerException(
                        "Native Dubbo async runtime is process-global and was already configured as "
                                + asyncConfig + "; requested " + requested);
            }
            return;
        }
        nativeConfigureAsync(workers, queueCapacity, threadStackBytes);
        nativeConfigureAsyncTransport(requested.transport());
        PENDING.primeGuard();
        asyncConfig = requested;
    }

    public static byte[] invoke(int clientId, byte[] requestBody, int timeoutMs) {
        return nativeInvoke(clientId, requestBody, timeoutMs);
    }

    public static CompletableFuture<byte[]> invokeAsync(int clientId, byte[] requestBody, int timeoutMs) {
        PendingNativeDubboInvocations.PendingCall pending = PENDING.begin(clientId);
        try {
            boolean accepted = nativeInvokeAsync(clientId, requestBody, timeoutMs, pending.callbackId());
            if (!accepted) {
                PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            } else {
                PENDING.accepted(pending, timeoutMs);
            }
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    @SuppressWarnings("unchecked")
    public static <R> R invokeByteArrayNoArgs(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            int timeoutMs) {
        return (R) nativeInvokeByteArrayNoArgs(clientId, serviceName, group, version, methodName, timeoutMs);
    }

    public static CompletableFuture<byte[]> invokeByteArrayNoArgsAsync(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            int timeoutMs) {
        PendingNativeDubboInvocations.PendingCall pending = PENDING.begin(clientId);
        try {
            boolean accepted = nativeInvokeByteArrayNoArgsAsync(
                    clientId,
                    serviceName,
                    group,
                    version,
                    methodName,
                    timeoutMs,
                    pending.callbackId());
            if (!accepted) {
                PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            } else {
                PENDING.accepted(pending, timeoutMs);
            }
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    public static CompletableFuture<NativeResponseHandle> invokeByteArrayNoArgsNativeJsonAsync(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            int timeoutMs) {
        PendingNativeDubboInvocations.PendingNativeResponseCall pending = PENDING.beginNativeResponse(clientId);
        try {
            boolean accepted = nativeInvokeByteArrayNoArgsNativeJsonAsync(
                    clientId,
                    serviceName,
                    group,
                    version,
                    methodName,
                    timeoutMs,
                    pending.callbackId());
            if (!accepted) {
                PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            } else {
                PENDING.accepted(pending, timeoutMs);
            }
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    public static CompletableFuture<NativeResponseHandle> invokeByteArrayArgNativeJsonAsync(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            byte[] arg0,
            int timeoutMs) {
        PendingNativeDubboInvocations.PendingNativeResponseCall pending = PENDING.beginNativeResponse(clientId);
        try {
            boolean accepted = nativeInvokeByteArrayArgNativeJsonAsync(
                    clientId,
                    serviceName,
                    group,
                    version,
                    methodName,
                    arg0,
                    timeoutMs,
                    pending.callbackId());
            if (!accepted) {
                PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            } else {
                PENDING.accepted(pending, timeoutMs);
            }
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    public static CompletableFuture<NativeResponseHandle> invokeLongByteArrayArgsNativeJsonAsync(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            long arg0,
            byte[] arg1,
            int timeoutMs) {
        PendingNativeDubboInvocations.PendingNativeResponseCall pending = PENDING.beginNativeResponse(clientId);
        try {
            boolean accepted = nativeInvokeLongByteArrayArgsNativeJsonAsync(
                    clientId,
                    serviceName,
                    group,
                    version,
                    methodName,
                    arg0,
                    arg1,
                    timeoutMs,
                    pending.callbackId());
            if (!accepted) {
                PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            } else {
                PENDING.accepted(pending, timeoutMs);
            }
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    static CompletableFuture<NativeResponseHandle> invokePrimitiveArgNativeJsonAsync(
            int clientId, String serviceName, String group, String version, String methodName,
            int kind, long value, int timeoutMs) {
        var pending = PENDING.beginNativeResponse(clientId);
        try {
            boolean accepted = nativeInvokePrimitiveArgNativeJsonAsync(
                    clientId, serviceName, group, version, methodName, kind, value, timeoutMs, pending.callbackId());
            if (!accepted) PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            else PENDING.accepted(pending, timeoutMs);
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    public static void closeClient(int clientId) {
        try {
            nativeCloseClient(clientId);
        } finally {
            PENDING.closeClient(clientId, new DubboConsumerException("Native Dubbo client was closed"));
        }
    }

    public static String metricsJson() {
        return nativeMetricsJson();
    }

    public static void resetMetrics() {
        nativeResetMetrics();
    }

    private static void loadNativeLibrary() {
        ClassLoader ownLoader = NativeDubboBridge.class.getClassLoader();
        if (loadFrameworkNativeBridge(ownLoader)) {
            return;
        }

        ClassLoader systemLoader = ClassLoader.getSystemClassLoader();
        if (systemLoader != ownLoader && loadFrameworkNativeBridge(systemLoader)) {
            return;
        }

        ClassLoader contextLoader = Thread.currentThread().getContextClassLoader();
        if (contextLoader != ownLoader
                && contextLoader != systemLoader
                && loadFrameworkNativeBridge(contextLoader)) {
            return;
        }
        System.loadLibrary("rust_hyper");
    }

    private static void verifyNativeDubboAbi() {
        int actual;
        try {
            actual = nativeDubboAbiVersion();
        } catch (UnsatisfiedLinkError e) {
            throw new DubboConsumerException(
                    "Native rust_hyper library does not expose the java-rust-dubbo ABI. "
                            + "Rebuild rust-spring and update the native DLL/SO resources.",
                    e);
        }
        if (actual != EXPECTED_DUBBO_NATIVE_ABI_VERSION) {
            throw new DubboConsumerException(
                    "Native java-rust-dubbo ABI mismatch: expected "
                            + EXPECTED_DUBBO_NATIVE_ABI_VERSION
                            + " but loaded "
                            + actual
                            + ". Rebuild rust-spring and update native resources.");
        }
    }

    private static boolean loadFrameworkNativeBridge(ClassLoader loader) {
        if (loader == null) {
            return false;
        }
        try {
            Class.forName("com.reactor.rust.bridge.NativeBridge", true, loader);
            return true;
        } catch (ClassNotFoundException ignored) {
            return false;
        } catch (LinkageError error) {
            throw new DubboConsumerException(
                    "rust-java-rest NativeBridge was found but failed to initialize. "
                            + "Use matching rust-java-rest, java-rust-dubbo, and native DLL/SO versions.",
                    error
            );
        }
    }

    private static void completeInvoke(long callbackId, byte[] responseBody, String errorMessage) {
        PENDING.complete(callbackId, responseBody, errorMessage);
    }

    private static void completeNativeResponseInvoke(
            long callbackId,
            int nativeResponseId,
            int statusCode,
            String contentType,
            String headers,
            String errorMessage) {
        boolean owned = PENDING.completeNativeResponse(
                callbackId, nativeResponseId, statusCode, contentType, headers, errorMessage);
        if (!owned && nativeResponseId > 0) {
            // ABI 7 already releases a registered response when this JNI callback
            // fails. Never silently accept ownership after cancellation/expiry.
            throw UnclaimedNativeResponse.INSTANCE;
        }
    }

    static int pendingCountForTest() {
        return PENDING.size();
    }

    private static final class UnclaimedNativeResponse extends RuntimeException {
        private static final UnclaimedNativeResponse INSTANCE = new UnclaimedNativeResponse();
        private UnclaimedNativeResponse() {
            super("Native response has no pending Java owner", null, false, false);
        }
    }

    private static final class AsyncConfig {
        private final int workers;
        private final int queueCapacity;
        private final String transport;
        private final int threadStackBytes;

        private AsyncConfig(int workers, int queueCapacity, String transport, int threadStackBytes) {
            if (workers < 1 || workers > 256) {
                throw new IllegalArgumentException("workers must be between 1 and 256");
            }
            if (queueCapacity < 1 || queueCapacity > 65_536) {
                throw new IllegalArgumentException("queueCapacity must be between 1 and 65536");
            }
            if (!"blocking".equals(transport) && !"tokio-demux".equals(transport)) {
                throw new IllegalArgumentException("transport must be blocking or tokio-demux");
            }
            if (threadStackBytes < 128 * 1024 || threadStackBytes > 8 * 1024 * 1024) {
                throw new IllegalArgumentException("threadStackBytes must be between 131072 and 8388608");
            }
            this.workers = workers;
            this.queueCapacity = queueCapacity;
            this.transport = transport;
            this.threadStackBytes = threadStackBytes;
        }

        int workers() { return workers; }
        int queueCapacity() { return queueCapacity; }
        String transport() { return transport; }
        int threadStackBytes() { return threadStackBytes; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof AsyncConfig other)) return false;
            return workers == other.workers
                    && queueCapacity == other.queueCapacity
                    && threadStackBytes == other.threadStackBytes
                    && transport.equals(other.transport);
        }

        @Override
        public int hashCode() {
            int h = workers;
            h = 31 * h + queueCapacity;
            h = 31 * h + transport.hashCode();
            return 31 * h + threadStackBytes;
        }
    }

    private static native int nativeDubboAbiVersion();

    private static native int nativeCreateClient(
            int timeoutMs,
            int maxInflight,
            int maxResponseBytes,
            int maxConnectionsPerEndpoint);

    private static native int nativeCreateClientWithIdleLimit(
            int timeoutMs,
            int maxInflight,
            int maxResponseBytes,
            int maxConnectionsPerEndpoint,
            int maxIdleConnectionsPerEndpoint);

    private static native int nativeCreateClientWithIdlePolicy(
            int timeoutMs,
            int maxInflight,
            int maxResponseBytes,
            int maxConnectionsPerEndpoint,
            int maxIdleConnectionsPerEndpoint,
            int idleConnectionTtlMs);

    private static native int nativeUpdateProviders(int clientId, String providers);

    private static native void nativeConfigureAsync(int workers, int queueCapacity, int threadStackBytes);

    private static native void nativeConfigureAsyncTransport(String transport);

    private static native byte[] nativeInvoke(int clientId, byte[] requestBody, int timeoutMs);

    private static native boolean nativeInvokeAsync(int clientId, byte[] requestBody, int timeoutMs, long callbackId);

    static int registerJsonSchema(int clientId, String schema) {
        return nativeRegisterJsonSchema(clientId, schema);
    }

    static CompletableFuture<byte[]> invokeRangeAsync(int clientId, byte[] bytes, int length, int timeoutMs) {
        var pending = PENDING.begin(clientId);
        try {
            if (nativeInvokeRangeAsync(clientId, bytes, length, timeoutMs, pending.callbackId(), 0)) {
                PENDING.accepted(pending, timeoutMs);
            } else PENDING.rejected(pending, "Native Dubbo async queue rejected call");
        } catch (RuntimeException | LinkageError error) { PENDING.rejected(pending, error); }
        return pending.future();
    }

    static CompletableFuture<NativeResponseHandle> invokeSchemaAsync(
            int clientId, byte[] bytes, int length, int timeoutMs, int schemaId) {
        var pending = PENDING.beginNativeResponse(clientId);
        try {
            if (nativeInvokeRangeAsync(clientId, bytes, length, timeoutMs, pending.callbackId(), schemaId)) {
                PENDING.accepted(pending, timeoutMs);
            } else PENDING.rejected(pending, "Native Dubbo async queue rejected call");
        } catch (RuntimeException | LinkageError error) { PENDING.rejected(pending, error); }
        return pending.future();
    }

    private static native int nativeRegisterJsonSchema(int clientId, String schema);
    static CompletableFuture<NativeResponseHandle> invokeEncodedAsync(int clientId, String service,
            String group, String version, String method, String descriptor, NativeRequestWriter request,
            int timeoutMs, int inputSchemaId, int outputSchemaId) {
        var pending = PENDING.beginNativeResponse(clientId);
        try {
            if (nativeInvokeEncodedAsync(clientId, service, group, version, method, descriptor,
                    request.bytes(), request.length(), timeoutMs, pending.callbackId(), inputSchemaId, outputSchemaId)) {
                PENDING.accepted(pending, timeoutMs);
            } else PENDING.rejected(pending, "Native Dubbo async queue rejected call");
        } catch (RuntimeException | LinkageError error) { PENDING.rejected(pending, error); }
        return pending.future();
    }
    static int registerRequestPlan(int clientId, String service, String group, String version,
            String method, String descriptor, int timeoutMs, int inputSchemaId, int outputSchemaId) {
        return nativeRegisterRequestPlan(clientId, service, group, version, method, descriptor,
                timeoutMs, inputSchemaId, outputSchemaId);
    }

    static CompletableFuture<NativeResponseHandle> invokePreparedAsync(
            int clientId, int planId, NativeRequestWriter request, int timeoutMs) {
        var pending = PENDING.beginNativeResponse(clientId);
        try {
            if (nativeInvokePreparedAsync(clientId, planId, request.bytes(), request.length(), pending.callbackId())) {
                PENDING.accepted(pending, timeoutMs);
            } else {
                PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            }
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    private static native int nativeRegisterRequestPlan(int clientId, String service, String group,
            String version, String method, String descriptor, int timeoutMs, int inputSchemaId, int outputSchemaId);
    private static native boolean nativeInvokePreparedAsync(
            int clientId, int planId, byte[] packed, int length, long callbackId);

    private static native boolean nativeInvokeEncodedAsync(int clientId, String service, String group,
            String version, String method, String descriptor, byte[] bytes, int length,
            int timeoutMs, long callbackId, int inputSchemaId, int outputSchemaId);
    private static native boolean nativeInvokeRangeAsync(int clientId, byte[] bytes, int length,
            int timeoutMs, long callbackId, int schemaId);

    private static native byte[] nativeInvokeByteArrayNoArgs(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            int timeoutMs);

    private static native boolean nativeInvokeByteArrayNoArgsAsync(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            int timeoutMs,
            long callbackId);

    private static native boolean nativeInvokeByteArrayNoArgsNativeJsonAsync(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            int timeoutMs,
            long callbackId);

    private static native boolean nativeInvokeByteArrayArgNativeJsonAsync(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            byte[] arg0,
            int timeoutMs,
            long callbackId);

    private static native boolean nativeInvokeLongByteArrayArgsNativeJsonAsync(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            long arg0,
            byte[] arg1,
            int timeoutMs,
            long callbackId);

    private static native boolean nativeInvokePrimitiveArgNativeJsonAsync(
            int clientId, String serviceName, String group, String version, String methodName,
            int kind, long value, int timeoutMs, long callbackId);

    static int tryRegisterMethodTemplate(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            String descriptor,
            int timeoutMs) {
        try {
            return nativeRegisterMethodTemplate(
                    clientId, serviceName, group, version, methodName, descriptor, timeoutMs);
        } catch (UnsatisfiedLinkError | DubboConsumerException fallback) {
            return -1;
        }
    }

    static CompletableFuture<NativeResponseHandle> invokeTemplateNoArgsNativeJsonAsync(
            int clientId, int templateId, int timeoutMs) {
        var pending = PENDING.beginNativeResponse(clientId);
        try {
            boolean accepted = nativeInvokeTemplateNoArgsNativeJsonAsync(
                    clientId, templateId, pending.callbackId());
            if (!accepted) PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            else PENDING.accepted(pending, timeoutMs);
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    static CompletableFuture<NativeResponseHandle> invokeTemplatePrimitiveArgNativeJsonAsync(
            int clientId, int templateId, int kind, long value, int timeoutMs) {
        var pending = PENDING.beginNativeResponse(clientId);
        try {
            boolean accepted = nativeInvokeTemplatePrimitiveArgNativeJsonAsync(
                    clientId, templateId, kind, value, pending.callbackId());
            if (!accepted) PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            else PENDING.accepted(pending, timeoutMs);
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    static CompletableFuture<NativeResponseHandle> invokeTemplateByteArrayArgNativeJsonAsync(
            int clientId, int templateId, byte[] arg0, int timeoutMs) {
        var pending = PENDING.beginNativeResponse(clientId);
        try {
            boolean accepted = nativeInvokeTemplateByteArrayArgNativeJsonAsync(
                    clientId, templateId, arg0, pending.callbackId());
            if (!accepted) PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            else PENDING.accepted(pending, timeoutMs);
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    static CompletableFuture<NativeResponseHandle> invokeTemplateLongByteArrayArgsNativeJsonAsync(
            int clientId, int templateId, long arg0, byte[] arg1, int timeoutMs) {
        var pending = PENDING.beginNativeResponse(clientId);
        try {
            boolean accepted = nativeInvokeTemplateLongByteArrayArgsNativeJsonAsync(
                    clientId, templateId, arg0, arg1, pending.callbackId());
            if (!accepted) PENDING.rejected(pending, "Native Dubbo async queue rejected the call");
            else PENDING.accepted(pending, timeoutMs);
        } catch (RuntimeException | LinkageError error) {
            PENDING.rejected(pending, error);
        }
        return pending.future();
    }

    private static native int nativeRegisterMethodTemplate(
            int clientId,
            String serviceName,
            String group,
            String version,
            String methodName,
            String descriptor,
            int timeoutMs);

    private static native boolean nativeInvokeTemplateNoArgsNativeJsonAsync(
            int clientId, int templateId, long callbackId);

    private static native boolean nativeInvokeTemplatePrimitiveArgNativeJsonAsync(
            int clientId, int templateId, int kind, long value, long callbackId);

    private static native boolean nativeInvokeTemplateByteArrayArgNativeJsonAsync(
            int clientId, int templateId, byte[] arg0, long callbackId);

    private static native boolean nativeInvokeTemplateLongByteArrayArgsNativeJsonAsync(
            int clientId, int templateId, long arg0, byte[] arg1, long callbackId);

    private static native void nativeCloseClient(int clientId);

    private static native String nativeMetricsJson();

    private static native void nativeResetMetrics();
}
