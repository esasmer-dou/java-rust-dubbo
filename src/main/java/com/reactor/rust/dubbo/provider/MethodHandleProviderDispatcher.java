package com.reactor.rust.dubbo.provider;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class MethodHandleProviderDispatcher<T> implements ProviderMethodDispatcher<T> {

    private static final Class<?>[] NO_PARAMETER_TYPES = new Class<?>[0];
    private static final Object[] NO_ARGUMENTS = new Object[0];

    private final String serviceName;
    private final Map<String, MethodPlan[]> methodsByName;

    private MethodHandleProviderDispatcher(String serviceName, Map<String, MethodPlan[]> methodsByName) {
        this.serviceName = serviceName;
        this.methodsByName = methodsByName;
    }

    static <T> MethodHandleProviderDispatcher<T> create(Class<T> serviceType, T service) {
        if (!serviceType.isInterface()) {
            throw new IllegalArgumentException("Dubbo service type must be an interface: " + serviceType.getName());
        }
        Map<String, List<MethodPlan>> grouped = new LinkedHashMap<>();
        for (Method method : serviceType.getMethods()) {
            if (method.getDeclaringClass() == Object.class) {
                continue;
            }
            MethodPlan plan = MethodPlan.create(method, service);
            String name = method.getName();
            List<MethodPlan> plans = grouped.get(name);
            if (plans == null) {
                plans = new ArrayList<>(2);
                grouped.put(name, plans);
            }
            Class<?>[] paramTypes = method.getParameterTypes();
            boolean duplicate = false;
            for (int i = 0; i < plans.size(); i++) {
                if (plans.get(i).hasParameters(paramTypes)) {
                    duplicate = true;
                    break;
                }
            }
            if (!duplicate) {
                plans.add(plan);
            }
        }
        Map<String, MethodPlan[]> compiled = new LinkedHashMap<>(grouped.size());
        for (Map.Entry<String, List<MethodPlan>> entry : grouped.entrySet()) {
            List<MethodPlan> plans = entry.getValue();
            compiled.put(entry.getKey(), plans.toArray(new MethodPlan[plans.size()]));
        }
        return new MethodHandleProviderDispatcher<>(serviceType.getName(), Map.copyOf(compiled));
    }

    @Override
    public Object invoke(T service, String methodName, Class<?>[] parameterTypes, Object[] arguments)
            throws Throwable {
        MethodPlan[] candidates = methodsByName.get(methodName);
        if (candidates == null) {
            throw new NoSuchMethodException(serviceName + "." + methodName);
        }
        Class<?>[] actualTypes = parameterTypes == null ? NO_PARAMETER_TYPES : parameterTypes;
        if (candidates.length == 1) {
            MethodPlan candidate = candidates[0];
            if (candidate.hasParameters(actualTypes)) {
                return candidate.invoke(arguments == null ? NO_ARGUMENTS : arguments);
            }
            throw new NoSuchMethodException(serviceName + "." + methodName + Arrays.toString(actualTypes));
        }
        for (MethodPlan candidate : candidates) {
            if (candidate.hasParameters(actualTypes)) {
                return candidate.invoke(arguments == null ? NO_ARGUMENTS : arguments);
            }
        }
        throw new NoSuchMethodException(serviceName + "." + methodName + Arrays.toString(actualTypes));
    }

    private static final class MethodPlan {

        private final Class<?>[] parameterTypes;
        private final MethodHandle spreader;
        private final boolean returnsVoid;

        private MethodPlan(Class<?>[] parameterTypes, MethodHandle spreader, boolean returnsVoid) {
            this.parameterTypes = parameterTypes;
            this.spreader = spreader;
            this.returnsVoid = returnsVoid;
        }

        static MethodPlan create(Method method, Object service) {
            try {
                boolean returnsVoid = method.getReturnType() == void.class;
                MethodHandle spreader = MethodHandles.publicLookup()
                        .unreflect(method)
                        .bindTo(service)
                        .asSpreader(Object[].class, method.getParameterCount())
                        .asType(MethodType.methodType(
                                returnsVoid ? void.class : Object.class,
                                Object[].class));
                return new MethodPlan(method.getParameterTypes(), spreader, returnsVoid);
            } catch (IllegalAccessException e) {
                throw new IllegalArgumentException(
                        "Dubbo provider method must be public: " + method.toGenericString(),
                        e);
            }
        }

        boolean hasParameters(Class<?>[] actualTypes) {
            int len = parameterTypes.length;
            if (actualTypes.length != len) {
                return false;
            }
            if (len == 0) {
                return true;
            }
            if (len == 1) {
                return parameterTypes[0] == actualTypes[0];
            }
            if (len == 2) {
                return parameterTypes[0] == actualTypes[0] && parameterTypes[1] == actualTypes[1];
            }
            for (int i = 0; i < len; i++) {
                if (parameterTypes[i] != actualTypes[i]) {
                    return false;
                }
            }
            return true;
        }

        Object invoke(Object[] arguments) throws Throwable {
            if (arguments.length != parameterTypes.length) {
                throw new IllegalArgumentException(
                        "Dubbo argument count mismatch: expected=" + parameterTypes.length
                                + " actual=" + arguments.length);
            }
            if (returnsVoid) {
                spreader.invokeExact(arguments);
                return null;
            }
            return (Object) spreader.invokeExact(arguments);
        }
    }
}
