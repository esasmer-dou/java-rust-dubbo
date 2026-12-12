package com.reactor.rust.dubbo.internal.nativeclient;

/**
 * Isolates Hessian Lite usage from the no-arg byte[] native fast path.
 *
 * <p>Keep this class out of hot native invokers unless argument encoding or non-byte[] response
 * decoding is actually required.</p>
 */
public final class NativeDubboLegacyCodec {

    private NativeDubboLegacyCodec() {
    }

    public static Object newPlan(
            String serviceName,
            String group,
            String version,
            String methodName,
            Class<?> returnType,
            Class<?>[] parameterTypes,
            String parameterTypesDesc,
            ClassLoader codecClassLoader
    ) {
        var plan = new NativeDubboCodec.MethodPlan(
                serviceName,
                group,
                version,
                methodName,
                returnType,
                parameterTypes,
                parameterTypesDesc,
                codecClassLoader
        );
        return new ScopedPlan(
                plan,
                NativeDubboCodec.serializerFactory(plan),
                NativeDubboCodec.preencodeHeader(plan)
        );
    }

    public static byte[] encodeRequest(Object plan, Object[] args, int timeoutMs) {
        try (var request = borrowRequest(plan, args, timeoutMs)) {
            return java.util.Arrays.copyOf(request.bytes(), request.length());
        }
    }

    public static NativeDubboCodec.EncodedRequest borrowRequest(Object plan, Object[] args, int timeoutMs) {
        if (plan instanceof ScopedPlan scoped) {
            return NativeDubboCodec.encodeBorrowedRequest(
                    scoped.method,
                    args,
                    timeoutMs,
                    scoped.factory,
                    scoped.encodedHeader,
                    scoped.encodedAttachments(timeoutMs));
        }
        return NativeDubboCodec.encodeBorrowedRequest((NativeDubboCodec.MethodPlan) plan, args, timeoutMs);
    }

    public static <R> R decodeResponse(byte[] body, Object plan) {
        if (plan instanceof ScopedPlan scoped) {
            return NativeDubboCodec.decodeResponse(body, scoped.method, scoped.factory);
        }
        return NativeDubboCodec.decodeResponse(body, (NativeDubboCodec.MethodPlan) plan);
    }

    // A live call plan, not a process cache, owns serializer metadata, pre-encoded header, and
    // pre-encoded attachment bytes for its active timeout.
    private static final class ScopedPlan {
        private final NativeDubboCodec.MethodPlan method;
        private final com.alibaba.com.caucho.hessian.io.SerializerFactory factory;
        private final byte[] encodedHeader;
        private volatile CachedAttachments cachedAttachments;

        private ScopedPlan(
                NativeDubboCodec.MethodPlan method,
                com.alibaba.com.caucho.hessian.io.SerializerFactory factory,
                byte[] encodedHeader) {
            this.method = method;
            this.factory = factory;
            this.encodedHeader = encodedHeader;
        }

        private byte[] encodedAttachments(int timeoutMs) {
            CachedAttachments cached = cachedAttachments;
            if (cached != null && cached.timeoutMs == timeoutMs) {
                return cached.bytes;
            }
            byte[] encoded = NativeDubboCodec.preencodeAttachments(method, timeoutMs);
            cachedAttachments = new CachedAttachments(timeoutMs, encoded);
            return encoded;
        }

        private record CachedAttachments(int timeoutMs, byte[] bytes) {}
    }
}
