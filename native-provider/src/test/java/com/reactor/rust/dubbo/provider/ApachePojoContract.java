package com.reactor.rust.dubbo.provider;

import com.reactor.rust.dubbo.runtime.*;
import java.util.ArrayList;
import java.util.List;
import com.reactor.rust.dubbo.provider.ApacheConsumerCompatibilityTest.ApacheService;
import com.reactor.rust.dubbo.provider.ApacheConsumerCompatibilityTest.Pojo;

/** Test-only explicit schema, not generated POJO support or a reflective provider fallback. */
public final class ApachePojoContract implements NativeServiceContract<ApacheService> {
    private final NativeServiceContract<ApacheConsumerCompatibilityTest.ScalarService> scalar = ApacheDefinition__NativeProvider.CONTRACT;
    private final int pojoId = scalar.methods().size() + 1;
    @Override public Class<ApacheService> serviceType() { return ApacheService.class; }
    @Override public String group() { return scalar.group(); }
    @Override public String version() { return scalar.version(); }
    @Override public List<Method> methods() {
        var methods = new ArrayList<>(scalar.methods());
        String type = "L" + Pojo.class.getName().replace('.', '/') + ";";
        methods.add(new Method(pojoId, "page", "(" + type + ")" + type, new Class<?>[]{Pojo.class}));
        return List.copyOf(methods);
    }
    @Override public ProviderMethodDispatcher<ApacheService> dispatcher() {
        var delegate = scalar.dispatcher();
        return (target, name, types, args) -> {
            if (!name.equals("page")) return delegate.invoke(target, name, types, args);
            if (args.length != 1 || types.length != 1 || types[0] != Pojo.class) throw new DubboCodecException("Invalid POJO method");
            return target.page((Pojo) args[0]);
        };
    }
    @Override public Object[] readArguments(int id, Hessian2Input in) { return id == pojoId ? new Object[]{read(in)} : scalar.readArguments(id, in); }
    @Override public Object readResult(int id, Hessian2Input in) { return id == pojoId ? read(in) : scalar.readResult(id, in); }
    @Override public void writeArguments(int id, Hessian2Output out, Object[] args) { if (id == pojoId) write(out, (Pojo) args[0]); else scalar.writeArguments(id, out, args); }
    @Override public void writeResult(int id, Hessian2Output out, Object value) { if (id == pojoId) write(out, (Pojo) value); else scalar.writeResult(id, out, value); }
    private static Pojo read(Hessian2Input in) {
        if (in.readNull()) return null;
        if (in.isReference()) return (Pojo) in.readReference();
        int ref = in.referenceCount();
        String[] fields = in.readObjectFields(Pojo.class.getName());
        if (fields.length != 2) throw new DubboCodecException("POJO schema mismatch");
        var value = new Pojo();
        int seen = 0;
        for (String field : fields) switch (field) {
            case "text" -> { if ((seen & 1) != 0) throw new DubboCodecException("Duplicate text"); seen |= 1; value.text = in.readString(); }
            case "count" -> { if ((seen & 2) != 0) throw new DubboCodecException("Duplicate count"); seen |= 2; value.count = in.readNull() ? null : in.readInt(); }
            default -> throw new DubboCodecException("Unknown POJO field");
        }
        if (seen != 3) throw new DubboCodecException("Missing POJO field");
        return in.completeReference(ref, value);
    }
    private static void write(Hessian2Output out, Pojo value) {
        if (value == null) { out.writeNull(); return; }
        out.writeObjectStart(Pojo.class.getName(), new String[]{"text", "count"});
        out.writeString(value.text);
        if (value.count == null) out.writeNull(); else out.writeInt(value.count);
    }
}
