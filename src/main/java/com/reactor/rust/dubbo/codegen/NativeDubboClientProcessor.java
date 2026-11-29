package com.reactor.rust.dubbo.codegen;

import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.FilerException;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedAnnotationTypes;
import javax.annotation.processing.SupportedSourceVersion;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.ArrayType;
import javax.lang.model.type.MirroredTypeException;
import javax.lang.model.type.PrimitiveType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.ElementFilter;
import javax.tools.Diagnostic;
import javax.tools.JavaFileObject;
import java.io.IOException;
import java.io.Writer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@SupportedSourceVersion(SourceVersion.RELEASE_21)
@SupportedAnnotationTypes({
        "com.reactor.rust.dubbo.codegen.GenerateNativeDubboClient",
        "com.reactor.rust.dubbo.codegen.GenerateNativeDubboClients",
        "com.reactor.rust.dubbo.codegen.EnableNativeDubboClients"
})
public final class NativeDubboClientProcessor extends AbstractProcessor {

    private final Set<String> generatedTypes = new HashSet<>();

    @Override
    public boolean process(Set<? extends TypeElement> annotations, RoundEnvironment roundEnvironment) {
        Set<Element> definitions = new HashSet<>();
        definitions.addAll(roundEnvironment.getElementsAnnotatedWith(GenerateNativeDubboClient.class));
        definitions.addAll(roundEnvironment.getElementsAnnotatedWith(GenerateNativeDubboClients.class));
        definitions.addAll(roundEnvironment.getElementsAnnotatedWith(EnableNativeDubboClients.class));
        for (Element element : definitions) {
            if (!(element instanceof TypeElement definition)) {
                error(element, "@GenerateNativeDubboClient requires a type declaration");
                continue;
            }
            GenerateNativeDubboClient[] configurations =
                    definition.getAnnotationsByType(GenerateNativeDubboClient.class);
            EnableNativeDubboClients lifecycle = definition.getAnnotation(EnableNativeDubboClients.class);
            if (lifecycle != null && configurations.length == 0) {
                error(definition, "@EnableNativeDubboClients requires at least one @GenerateNativeDubboClient");
                continue;
            }
            List<GeneratedClient> generatedClients = new ArrayList<>(configurations.length);
            for (GenerateNativeDubboClient configuration : configurations) {
                try {
                    generatedClients.add(generate(definition, configuration, configurations.length > 1));
                } catch (FilerException duplicate) {
                    error(definition, "Native Dubbo client was generated more than once: " + duplicate.getMessage());
                } catch (RuntimeException | IOException failure) {
                    error(definition, "Native Dubbo client generation failed: " + failure.getMessage());
                }
            }
            if (lifecycle != null && generatedClients.size() == configurations.length) {
                try {
                    generateConfiguration(definition, lifecycle, generatedClients);
                } catch (RuntimeException | IOException failure) {
                    error(definition, "Native Dubbo configuration generation failed: " + failure.getMessage());
                }
            }
        }
        return false;
    }

    private GeneratedClient generate(
            TypeElement definition,
            GenerateNativeDubboClient annotation,
            boolean repeatedDefinition) throws IOException {
        TypeMirror serviceMirror = serviceMirror(annotation);
        Element serviceElement = processingEnv.getTypeUtils().asElement(serviceMirror);
        if (!(serviceElement instanceof TypeElement service) || service.getKind() != ElementKind.INTERFACE) {
            throw new IllegalArgumentException("service must reference an interface");
        }
        if (!service.getTypeParameters().isEmpty()) {
            throw new IllegalArgumentException("generic service interfaces are not supported: "
                    + service.getQualifiedName());
        }

        String packageName = processingEnv.getElementUtils().getPackageOf(definition).getQualifiedName().toString();
        String generatedName = annotation.generatedName().isBlank()
                ? repeatedDefinition
                        ? service.getSimpleName() + "Client"
                        : defaultGeneratedName(definition.getSimpleName().toString())
                : annotation.generatedName().trim();
        if (!SourceVersion.isIdentifier(generatedName)) {
            throw new IllegalArgumentException("generatedName must be a Java identifier: " + generatedName);
        }
        String qualifiedName = packageName.isEmpty() ? generatedName : packageName + "." + generatedName;
        if (!generatedTypes.add(qualifiedName)) {
            return generatedClient(generatedName, qualifiedName, annotation);
        }

        List<ExecutableElement> methods = serviceMethods(service);
        if (methods.isEmpty()) {
            throw new IllegalArgumentException("service interface has no invocable methods: "
                    + service.getQualifiedName());
        }
        rejectOverloads(methods);

        JavaFileObject source = processingEnv.getFiler().createSourceFile(qualifiedName, definition, service);
        try (Writer writer = source.openWriter()) {
            writer.write(source(packageName, generatedName, service, methods, annotation));
        }
        return generatedClient(generatedName, qualifiedName, annotation);
    }

    private void generateConfiguration(
            TypeElement definition,
            EnableNativeDubboClients annotation,
            List<GeneratedClient> clients) throws IOException {
        String packageName = processingEnv.getElementUtils().getPackageOf(definition)
                .getQualifiedName().toString();
        String simpleName = annotation.generatedConfigurationName().isBlank()
                ? definition.getSimpleName() + "__DubboConfiguration"
                : annotation.generatedConfigurationName().trim();
        if (!SourceVersion.isIdentifier(simpleName)) {
            throw new IllegalArgumentException(
                    "generatedConfigurationName must be a Java identifier: " + simpleName);
        }
        String qualifiedName = packageName.isEmpty() ? simpleName : packageName + "." + simpleName;
        if (!generatedTypes.add(qualifiedName)) {
            return;
        }
        JavaFileObject source = processingEnv.getFiler().createSourceFile(qualifiedName, definition);
        try (Writer out = source.openWriter()) {
            if (!packageName.isEmpty()) {
                out.write("package " + packageName + ";\n\n");
            }
            out.write("@com.reactor.rust.di.annotation.Configuration\n");
            out.write("public final class " + simpleName + " {\n");
            out.write("    private final com.reactor.rust.dubbo.support.DubboConsumerSupport support;\n");
            out.write("    private final com.reactor.rust.dubbo.NativeDubboConsumerClient client;\n\n");
            out.write("    public " + simpleName + "() {\n");
            out.write("        support = com.reactor.rust.dubbo.support.DubboConsumerSupport"
                    + ".fromProperties(com.reactor.rust.config.PropertiesLoader.getAll())"
                    + ".discoveryProperty(\"" + escape(annotation.discoveryProperty()) + "\");\n");
            if (annotation.staticOnly()) {
                out.write("        support.requireStaticDiscovery();\n");
            }
            out.write("        client = com.reactor.rust.dubbo.NativeDubboConsumers.create(support."
                    + (annotation.staticOnly() ? "staticConfig" : "config") + "());\n");
            out.write("    }\n\n");
            for (GeneratedClient generatedClient : clients) {
                if (!generatedClient.enabledProperty().isBlank()) {
                    out.write("    @com.reactor.rust.annotations.RequiresProperty(name = \""
                            + escape(generatedClient.enabledProperty()) + "\", value = \""
                            + escape(generatedClient.havingValue()) + "\", matchIfMissing = "
                            + generatedClient.matchIfMissing() + ")\n");
                }
                out.write("    @com.reactor.rust.di.annotation.Bean\n");
                out.write("    public " + generatedClient.qualifiedName() + " "
                        + beanName(generatedClient.simpleName()) + "() {\n");
                out.write("        return " + generatedClient.qualifiedName()
                        + ".create(client, support);\n");
                out.write("    }\n\n");
            }
            out.write("    @com.reactor.rust.di.annotation.PreDestroy\n");
            out.write("    public void close() { client.close(); }\n");
            out.write("}\n");
        }
    }

    private List<ExecutableElement> serviceMethods(TypeElement service) {
        Map<String, ExecutableElement> methods = new LinkedHashMap<>();
        collectServiceMethods(service, methods, new HashSet<>());
        List<ExecutableElement> ordered = new ArrayList<>(methods.values());
        ordered.sort(Comparator.comparing(NativeDubboClientProcessor::methodSignature));
        return List.copyOf(ordered);
    }

    private void collectServiceMethods(
            TypeElement service,
            Map<String, ExecutableElement> methods,
            Set<String> visitedInterfaces) {
        String serviceName = service.getQualifiedName().toString();
        if (!visitedInterfaces.add(serviceName)) {
            return;
        }
        for (TypeMirror parentMirror : service.getInterfaces()) {
            Element parent = processingEnv.getTypeUtils().asElement(parentMirror);
            if (parent instanceof TypeElement parentInterface) {
                collectServiceMethods(parentInterface, methods, visitedInterfaces);
            }
        }
        for (ExecutableElement method : ElementFilter.methodsIn(service.getEnclosedElements())) {
            if (!method.getModifiers().contains(Modifier.STATIC)) {
                methods.put(methodSignature(method), method);
            }
        }
    }

    private static String methodSignature(ExecutableElement method) {
        return method.getSimpleName() + "(" + method.getParameters().stream()
                .map(parameter -> parameter.asType().toString())
                .collect(Collectors.joining(",")) + ")";
    }

    private String source(
            String packageName,
            String generatedName,
            TypeElement service,
            List<ExecutableElement> methods,
            GenerateNativeDubboClient config) {
        String serviceType = service.getQualifiedName().toString();
        StringBuilder out = new StringBuilder(8_192);
        if (!packageName.isEmpty()) {
            out.append("package ").append(packageName).append(";\n\n");
        }
        out.append("import com.reactor.rust.dubbo.DubboReferenceSpec;\n")
                .append("import com.reactor.rust.dubbo.NativeDubboConsumerClient;\n")
                .append("import com.reactor.rust.dubbo.NativeDubboMethodInvoker;\n")
                .append("import com.reactor.rust.dubbo.NativeResponseHandle;\n");
        if (config.retryReads()) {
            out.append("import com.reactor.rust.dubbo.policy.DubboReadRetry;\n");
        }
        out.append("import com.reactor.rust.dubbo.support.DubboConsumerSupport;\n")
                .append("import java.util.concurrent.CompletableFuture;\n\n")
                .append("public final class ").append(generatedName).append(" {\n\n");

        for (ExecutableElement method : methods) {
            out.append("    private final NativeDubboMethodInvoker<")
                    .append(boxedType(method.getReturnType()))
                    .append("> ").append(method.getSimpleName()).append(";\n");
        }
        if (config.exposeMetrics()) {
            out.append("    private final NativeDubboConsumerClient client;\n");
        }
        if (config.retryReads()) {
            out.append("    private final boolean retryReads;\n");
        }

        out.append("\n    private ").append(generatedName).append("(\n");
        for (int index = 0; index < methods.size(); index++) {
            ExecutableElement method = methods.get(index);
            out.append("            NativeDubboMethodInvoker<")
                    .append(boxedType(method.getReturnType())).append("> ")
                    .append(method.getSimpleName());
            if (index + 1 < methods.size() || config.exposeMetrics() || config.retryReads()) {
                out.append(',');
            }
            out.append('\n');
        }
        if (config.exposeMetrics()) {
            out.append("            NativeDubboConsumerClient client")
                    .append(config.retryReads() ? ",\n" : "\n");
        }
        if (config.retryReads()) {
            out.append("            boolean retryReads\n");
        }
        out.append("    ) {\n");
        for (ExecutableElement method : methods) {
            String name = method.getSimpleName().toString();
            out.append("        this.").append(name).append(" = ").append(name).append(";\n");
        }
        if (config.exposeMetrics()) {
            out.append("        this.client = client;\n");
        }
        if (config.retryReads()) {
            out.append("        this.retryReads = retryReads;\n");
        }
        out.append("    }\n\n")
                .append("    public static ").append(generatedName).append(" create(\n")
                .append("            NativeDubboConsumerClient client,\n")
                .append("            DubboConsumerSupport support) {\n")
                .append("        DubboReferenceSpec<").append(serviceType).append("> spec = ")
                .append(referenceExpression(serviceType, config)).append(";\n")
                .append("        return new ").append(generatedName).append("(\n");
        for (int index = 0; index < methods.size(); index++) {
            out.append("                ").append(invokerExpression(methods.get(index)));
            if (index + 1 < methods.size() || config.exposeMetrics() || config.retryReads()) {
                out.append(',');
            }
            out.append('\n');
        }
        if (config.exposeMetrics()) {
            out.append("                client").append(config.retryReads() ? ",\n" : "\n");
        }
        if (config.retryReads()) {
            out.append("                support.booleanProperty(\"")
                    .append(escape(config.retryProperty())).append("\", false)\n");
        }
        out.append("        );\n    }\n\n");

        for (ExecutableElement method : methods) {
            appendAsyncMethod(out, method, config.retryReads(), false);
            if (supportsNativeJson(method) || nativeJsonSchema(method.getReturnType(), new HashSet<>()) != null
                    || isByteArray(method.getReturnType()) && nativeRequestSchema(method) != null) {
                appendAsyncMethod(out, method, config.retryReads(), true);
            }
        }
        if (config.exposeMetrics()) {
            out.append("    public String nativeMetricsJson() {\n")
                    .append("        return client.nativeMetricsJson();\n")
                    .append("    }\n\n");
        }
        if (methods.stream().anyMatch(method -> isParameterized(method.getReturnType()))) {
            out.append("    @SuppressWarnings({\"unchecked\", \"rawtypes\"})\n")
                    .append("    private static <T> NativeDubboMethodInvoker<T> typed(NativeDubboMethodInvoker invoker) {\n")
                    .append("        return (NativeDubboMethodInvoker<T>) invoker;\n")
                    .append("    }\n\n");
        }
        return out.append("}\n").toString();
    }

    private static boolean supportsNativeJson(ExecutableElement method) {
        if (!isByteArray(method.getReturnType())) {
            return false;
        }
        List<? extends VariableElement> parameters = method.getParameters();
        return switch (parameters.size()) {
            case 0 -> true;
            case 1 -> isByteArray(parameters.get(0).asType()) || switch (parameters.get(0).asType().getKind()) {
                case INT, LONG, BOOLEAN -> true;
                default -> false;
            };
            case 2 -> parameters.get(0).asType().getKind() == TypeKind.LONG
                    && isByteArray(parameters.get(1).asType());
            default -> false;
        };
    }

    // Closed schemas are derived at compile time; no reflection or runtime type scanning.
    private String nativeJsonSchema(TypeMirror type, Set<String> visiting) {
        String scalar = switch (type.toString()) {
            case "java.lang.String" -> "string";
            case "int", "java.lang.Integer" -> "int";
            case "long", "java.lang.Long" -> "long";
            case "boolean", "java.lang.Boolean" -> "boolean";
            case "double", "java.lang.Double" -> "double";
            default -> null;
        };
        if (scalar != null) return "\"" + scalar + "\"";
        if (!(type instanceof javax.lang.model.type.DeclaredType declared)
                || !(declared.asElement() instanceof TypeElement element)) return null;
        if (visiting.size() >= 16) return null;
        String name = element.getQualifiedName().toString();
        if (!visiting.add(name)) return null;
        try {
            if (name.equals("java.util.List") && declared.getTypeArguments().size() == 1) {
                String item = nativeJsonSchema(declared.getTypeArguments().get(0), visiting);
                return item == null ? null : "{\"list\":" + item + "}";
            }
            if (element.getKind() != javax.lang.model.element.ElementKind.RECORD
                    || !declared.getTypeArguments().isEmpty() || element.getRecordComponents().size() > 64) return null;
            List<String> fields = new ArrayList<>();
            for (var component : element.getRecordComponents()) {
                String fieldSchema = nativeJsonSchema(component.asType(), visiting);
                if (fieldSchema == null) return null;
                fields.add("[\"" + component.getSimpleName() + "\"," + fieldSchema + "]");
            }
            String binaryName = processingEnv.getElementUtils().getBinaryName(element).toString();
            return "{\"record\":\"" + binaryName + "\",\"fields\":[" + String.join(",", fields) + "]}";
        } finally { visiting.remove(name); }
    }

    private static boolean isByteArray(TypeMirror type) {
        return type.getKind() == TypeKind.ARRAY
                && ((ArrayType) type).getComponentType().getKind() == TypeKind.BYTE;
    }

    private String nativeRequestSchema(ExecutableElement method) {
        if (method.getParameters().isEmpty() || method.getParameters().size() > 64) return null;
        List<String> fields = new ArrayList<>();
        for (var parameter : method.getParameters()) {
            String schema = nativeJsonSchema(parameter.asType(), new HashSet<>());
            if (schema == null) return null;
            fields.add("[\"" + parameter.getSimpleName() + "\"," + schema + "]");
        }
        return "{\"record\":\"arguments\",\"fields\":[" + String.join(",", fields) + "]}";
    }

    private void appendPackedValue(StringBuilder out, TypeMirror type, String value, int depth, String prefix) {
        if (type instanceof javax.lang.model.type.DeclaredType declared
                && declared.asElement() instanceof TypeElement element
                && element.getKind() == javax.lang.model.element.ElementKind.RECORD) {
            String local = prefix + "record" + depth;
            out.append("        var ").append(local).append(" = ").append(value).append(";\n")
                    .append("        if (").append(prefix).append("writer.present(").append(local).append(")) {\n");
            for (var component : element.getRecordComponents()) {
                out.append("        {\n");
                appendPackedValue(out, component.asType(), local + "." + component.getSimpleName() + "()", depth + 1, prefix);
                out.append("        }\n");
            }
            out.append("        }\n");
        } else if (type instanceof javax.lang.model.type.DeclaredType declared
                && declared.asElement().toString().equals("java.util.List")) {
            String local = prefix + "list" + depth;
            out.append("        var ").append(local).append(" = ").append(value).append(";\n")
                    .append("        if (").append(prefix).append("writer.list(").append(local).append(")) {\n")
                    .append("        for (var ").append(prefix).append("item").append(depth).append(" : ").append(local).append(") {\n");
            appendPackedValue(out, declared.getTypeArguments().get(0), prefix + "item" + depth, depth + 1, prefix);
            out.append("        }\n        }\n");
        } else out.append("        ").append(prefix).append("writer.value(").append(value).append(");\n");
    }

    private static String referenceExpression(String serviceType, GenerateNativeDubboClient config) {
        if (config.group().isBlank() && config.version().isBlank()) {
            return "support.reference(" + serviceType + ".class)";
        }
        StringBuilder expression = new StringBuilder("support.referenceBuilder(")
                .append(serviceType).append(".class)");
        if (!config.group().isBlank()) {
            expression.append(".group(\"").append(escape(config.group().trim())).append("\")");
        }
        if (!config.version().isBlank()) {
            expression.append(".version(\"").append(escape(config.version().trim())).append("\")");
        }
        return expression.append(".build()").toString();
    }

    private void appendAsyncMethod(
            StringBuilder out,
            ExecutableElement method,
            boolean retryReads,
            boolean nativeJson) {
        String methodName = method.getSimpleName().toString();
        String resultType = nativeJson ? "NativeResponseHandle" : boxedType(method.getReturnType());
        String suffix = nativeJson ? "NativeJsonAsync" : "Async";
        out.append("    public CompletableFuture<").append(resultType).append("> ")
                .append(methodName).append(suffix).append('(')
                .append(parameterDeclarations(method)).append(") {\n");
        String requestSchema = nativeJson && !supportsNativeJson(method) ? nativeRequestSchema(method) : null;
        if (requestSchema != null) {
            String prefix = "_native";
            while (hasParameterPrefix(method, prefix)) prefix += "_";
            String packedMethod = methodName + "PackedNativeJsonAsync";
            String invocation = packedMethod + "(" + argumentNames(method) + ")";
            if (retryReads) out.append("        return retryReads ? DubboReadRetry.onceOnConnectionAbort(true, () -> ")
                    .append(invocation).append(") : ").append(invocation).append(";\n");
            else out.append("        return ").append(invocation).append(";\n");
            out.append("    }\n\n    private CompletableFuture<NativeResponseHandle> ").append(packedMethod)
                    .append('(').append(parameterDeclarations(method)).append(") {\n")
                    .append("        try (var ").append(prefix).append("writer = com.reactor.rust.dubbo.NativeRequestWriter.borrow()) {\n");
            // Each parameter has its own lexical scope, so sibling record locals cannot collide.
            for (var parameter : method.getParameters()) {
                out.append("        {\n");
                appendPackedValue(out, parameter.asType(), parameter.getSimpleName().toString(), 0, prefix);
                out.append("        }\n");
            }
            String response = isByteArray(method.getReturnType()) ? "" : nativeJsonSchema(method.getReturnType(), new HashSet<>());
            out.append("        return ").append(methodName).append(".invokeNativeEncodedJsonResponseAsync(\"")
                    .append(escape(requestSchema)).append("\", \"").append(escape(response)).append("\", ").append(prefix).append("writer);\n")
                    .append("        }\n    }\n\n");
            return;
        }
        String arguments = argumentNames(method);
        boolean schemaPath = nativeJson && !supportsNativeJson(method);
        if ((!nativeJson || schemaPath) && method.getParameters().size() == 1
                && method.getParameters().get(0).asType().getKind() == TypeKind.ARRAY) {
            // An Object[] argument must remain one argument, not expand into varargs.
            arguments = "(Object) " + arguments;
        }
        String invocation = schemaPath
                ? methodName + ".invokeNativeTypedJsonResponseAsync(\""
                    + escape(nativeJsonSchema(method.getReturnType(), new HashSet<>())) + "\""
                    + (arguments.isEmpty() ? "" : ", " + arguments) + ")"
                : methodName + "." + (nativeJson ? "invokeNativeJsonResponseAsync" : "invokeAsync")
                    + "(" + arguments + ")";
        if (retryReads) {
            out.append("        if (!retryReads) {\n")
                    .append("            return ").append(invocation).append(";\n")
                    .append("        }\n")
                    .append("        return DubboReadRetry.onceOnConnectionAbort(true, () -> ")
                    .append(invocation).append(");\n");
        } else {
            out.append("        return ").append(invocation).append(";\n");
        }
        out.append("    }\n\n");
    }

    private static boolean hasParameterPrefix(ExecutableElement method, String prefix) {
        return method.getParameters().stream().anyMatch(p -> p.getSimpleName().toString().startsWith(prefix));
    }

    private String invokerExpression(ExecutableElement method) {
        StringBuilder expression = new StringBuilder();
        boolean parameterized = isParameterized(method.getReturnType());
        if (parameterized) {
            expression.append("typed(");
        }
        expression.append("client.method(spec, \"")
                .append(method.getSimpleName()).append("\", ")
                .append(classLiteral(method.getReturnType()));
        for (VariableElement parameter : method.getParameters()) {
            expression.append(", ").append(parameterClassLiteral(parameter.asType()));
        }
        expression.append(')');
        if (parameterized) {
            expression.append(')');
        }
        return expression.toString();
    }

    private String parameterDeclarations(ExecutableElement method) {
        return method.getParameters().stream()
                .map(parameter -> parameter.asType() + " " + parameter.getSimpleName())
                .collect(Collectors.joining(", "));
    }

    private String argumentNames(ExecutableElement method) {
        return method.getParameters().stream()
                .map(parameter -> parameter.getSimpleName().toString())
                .collect(Collectors.joining(", "));
    }

    private String boxedType(TypeMirror type) {
        if (type.getKind().isPrimitive()) {
            return processingEnv.getTypeUtils().boxedClass((PrimitiveType) type).getQualifiedName().toString();
        }
        return type.toString();
    }

    private String classLiteral(TypeMirror type) {
        TypeMirror classType = type.getKind().isPrimitive()
                ? processingEnv.getTypeUtils().boxedClass((PrimitiveType) type).asType()
                : processingEnv.getTypeUtils().erasure(type);
        return classType + ".class";
    }

    private String parameterClassLiteral(TypeMirror type) {
        TypeMirror classType = type.getKind().isPrimitive()
                ? type
                : processingEnv.getTypeUtils().erasure(type);
        return classType + ".class";
    }

    private static boolean isParameterized(TypeMirror type) {
        return type.toString().indexOf('<') >= 0;
    }

    private static TypeMirror serviceMirror(GenerateNativeDubboClient annotation) {
        try {
            annotation.service();
            throw new IllegalStateException("service type mirror was not provided by javac");
        } catch (MirroredTypeException mirrored) {
            return mirrored.getTypeMirror();
        }
    }

    private static String defaultGeneratedName(String definitionName) {
        return definitionName.endsWith("Definition")
                ? definitionName.substring(0, definitionName.length() - "Definition".length())
                : definitionName + "Generated";
    }

    private static void rejectOverloads(List<ExecutableElement> methods) {
        Set<String> names = new HashSet<>();
        for (ExecutableElement method : methods) {
            String name = method.getSimpleName().toString();
            if (!names.add(name)) {
                throw new IllegalArgumentException("overloaded service methods are not supported: " + name);
            }
            if (method.getReturnType().getKind() == TypeKind.VOID) {
                throw new IllegalArgumentException("void service methods are not supported: " + name);
            }
            if (!method.getTypeParameters().isEmpty()) {
                throw new IllegalArgumentException("generic service methods are not supported: " + name);
            }
            if (containsTypeVariable(method.getReturnType())
                    || method.getParameters().stream()
                    .anyMatch(parameter -> containsTypeVariable(parameter.asType()))) {
                throw new IllegalArgumentException(
                        "unresolved generic service types are not supported: " + methodSignature(method));
            }
        }
    }

    private static boolean containsTypeVariable(TypeMirror type) {
        return switch (type.getKind()) {
            case TYPEVAR, WILDCARD, INTERSECTION, UNION -> true;
            case ARRAY -> containsTypeVariable(((ArrayType) type).getComponentType());
            case DECLARED -> ((javax.lang.model.type.DeclaredType) type).getTypeArguments().stream()
                    .anyMatch(NativeDubboClientProcessor::containsTypeVariable);
            default -> false;
        };
    }

    private void error(Element element, String message) {
        processingEnv.getMessager().printMessage(Diagnostic.Kind.ERROR, message, element);
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String beanName(String simpleName) {
        return Character.toLowerCase(simpleName.charAt(0)) + simpleName.substring(1);
    }

    private static GeneratedClient generatedClient(
            String simpleName,
            String qualifiedName,
            GenerateNativeDubboClient annotation) {
        return new GeneratedClient(
                simpleName,
                qualifiedName,
                annotation.enabledProperty().trim(),
                annotation.havingValue().trim(),
                annotation.matchIfMissing());
    }

    private record GeneratedClient(
            String simpleName,
            String qualifiedName,
            String enabledProperty,
            String havingValue,
            boolean matchIfMissing) {}
}
