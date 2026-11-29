package com.reactor.rust.dubbo.provider;

import com.reactor.rust.dubbo.runtime.NativeDubboBridge;
import com.alibaba.com.caucho.hessian.io.SerializerFactory;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Serializable;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import org.apache.dubbo.config.ApplicationConfig;
import org.apache.dubbo.config.ReferenceConfig;
import org.apache.dubbo.config.RegistryConfig;
import org.apache.dubbo.common.serialize.hessian2.Hessian2FactoryManager;
import org.apache.dubbo.common.serialize.hessian2.Hessian2SerializerFactory;
import org.apache.dubbo.common.utils.SerializeSecurityManager;
import org.apache.dubbo.rpc.cluster.ClusterInvoker;
import org.apache.dubbo.rpc.cluster.directory.AbstractDirectory;
import org.apache.dubbo.rpc.model.FrameworkModel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;
import static org.junit.jupiter.api.Assertions.*;

/** EmaTech only: actual Apache TCP consumer against this adapter, not the engine's manual dispatcher. */
@ResourceLock("native-dubbo-runtime")
public class ApacheConsumerCompatibilityTest {
    private static final String GROUP = "p04-apache";
    private static final String VERSION = "1.0.0";

    @Test
    @Timeout(45)
    void apacheConsumerUsesGeneratedAdapterAndRecoversAfterBusinessAndIdentityErrors() throws Exception {
        verifyInputs();
        var calls = new AtomicInteger();
        int port = freePort();
        NativeProviderFactory.Running provider = start(port, new Service(calls, ""));
        try (provider; Consumer consumer = consumer(port, GROUP, VERSION)) {
            ApacheService client = consumer.reference.get();
            assertEquals("\u0130stanbul \ud83d\ude80", client.echo("\u0130stanbul \ud83d\ude80"));
            assertNull(client.echo(null));
            byte[] large = new byte[70_000];
            Arrays.fill(large, (byte) 0xe7);
            assertArrayEquals(large, client.binary(large));
            assertNull(client.binary(null));
            assertArrayEquals(new byte[0], client.binary(new byte[0]));
            assertEquals(Character.valueOf('\u0130'), client.character('\u0130'));
            assertNull(client.character(null));
            List<String> strings = Arrays.asList("\u00c7a\u011fr\u0131", null, "");
            assertEquals(strings, client.strings(strings));
            client.signal("once");
            RuntimeException business = assertThrows(RuntimeException.class, () -> client.fail("once"));
            assertTrue(business.getMessage().contains("p04-business:once"), business.toString());
            assertEquals("after-business", client.echo("after-business"));
            assertEquals(11, calls.get(), "No business replay, including void and exception results");
            assertEquals(1, gauge("providerActiveConnections"), "One configured Apache connection stays active");
            for (String[] identity : new String[][]{{"wrong-group", VERSION}, {GROUP, "wrong-version"}}) {
                try (Consumer wrong = consumer(port, identity[0], identity[1])) {
                    assertThrows(RuntimeException.class, () -> wrong.reference.get().echo("must-not-run"));
                }
                assertEquals(11, calls.get(), "Identity mismatch must not execute Java business");
            }
            assertEquals("after-identity", client.echo("after-identity"));
            assertEquals(12, calls.get());
            System.out.println("P04_APACHE_CALLS_PASS calls=12 largeBytes=70000 retries=0");

            Pojo result = client.page(new Pojo("\u0130pek \ud83d\ude80", 7));
            assertEquals("\u0130pek \ud83d\ude80", result.text);
            assertEquals(Integer.valueOf(7), result.count);
            Pojo nullable = client.page(new Pojo(null, null));
            assertNull(nullable.text);
            assertNull(nullable.count);
            assertNull(client.page(null));
            assertEquals("after-pojo", client.echo("after-pojo"));
            assertEquals(16, calls.get(), "Three POJO calls and recovery execute exactly once");
            System.out.println("P04_APACHE_POJO_PASS roundTrips=3 calls=16 binding=explicit-closed-schema");
        }
        assertClean(provider);
    }

    @Test
    @Timeout(15)
    void defaultApacheHessianRejectsJava21RecordSchema() throws Exception {
        verifyInputs();
        FrameworkModel framework = new FrameworkModel();
        try {
            SerializerFactory factory = serializerFactory(framework);
            assertInstanceOf(Hessian2SerializerFactory.class, factory);
            IllegalArgumentException rejected = assertThrows(IllegalArgumentException.class,
                    () -> factory.getDeserializer(Page.class));
            assertTrue(rejected.getMessage().contains("[Serialization Security]"), rejected.toString());
            assertTrue(rejected.getMessage().contains(Page.class.getName()), rejected.toString());
            assertTrue(rejected.getMessage().contains("STRICT"), rejected.toString());
            framework.getBeanFactory().getOrRegisterBean(SerializeSecurityManager.class)
                    .addToAllowed(Page.class.getName());
            UnsupportedOperationException failure = assertThrows(UnsupportedOperationException.class,
                    () -> factory.getDeserializer(Page.class));
            assertTrue(failure.getMessage().contains("can't get field offset on a record class:"), failure.toString());
            assertTrue(failure.getMessage().contains(Page.class.getName() + ".rows"), failure.toString());
            System.out.println("P04_APACHE_RECORDS_UNADAPTED_UNSUPPORTED consumer=3.3.0-beta.4 hessian=4.0.3");
        } finally {
            framework.destroy();
        }
    }

    @Test
    @Timeout(120)
    void sameApacheConsumerReusesConnectionsAndReconnectsAfterProviderProcessRestart() throws Exception {
        verifyInputs();
        assertTrue(Files.isDirectory(Path.of("/proc/self/fd")), "Linux EmaTech socket ownership evidence required");
        Path evidence = Files.createTempDirectory(Path.of(required("p04.evidence.dir")), "restart-");
        int port = freePort();
        try (ProviderProcess first = providerProcess(port, "first:", evidence);
             Consumer consumer = consumer(port, GROUP, VERSION)) {
            ApacheService client = consumer.reference.get();
            assertEquals("first:one", client.echo("one"));
            String oldSocket = awaitConnection(first.process, port);
            assertEquals("first:two", client.echo("two"));
            assertEquals(oldSocket, connection(first.process, port));
            Pojo firstPojo = client.page(new Pojo("three", 3));
            assertEquals("three", firstPojo.text);
            assertEquals(Integer.valueOf(3), firstPojo.count);
            assertEquals(oldSocket, connection(first.process, port));
            first.stop(3);
            assertThrows(RuntimeException.class, () -> client.echo("during-outage"),
                    "Failfast consumer must not fabricate a result while no provider exists");

            try (ProviderProcess second = providerProcess(port, "second:", evidence)) {
                assertNotEquals(first.process.pid(), second.process.pid());
                assertSame(client, consumer.reference.get(), "No replacement reference/proxy on restart");
                String newSocket = awaitRecoveredConnection(consumer, second.process, port);
                assertEquals("second:one", client.echo("one"));
                assertEquals(newSocket, connection(second.process, port));
                assertEquals("second:two", client.echo("two"));
                assertEquals(newSocket, connection(second.process, port));
                Pojo secondPojo = client.page(new Pojo("three", 3));
                assertEquals("three", secondPojo.text);
                assertEquals(Integer.valueOf(3), secondPojo.count);
                assertEquals(newSocket, connection(second.process, port));
                second.stop(3);
                System.out.println("P04_APACHE_RESTART_PASS generations=2 calls=3+3 sameProxy=true retries=0");
                System.out.println("P04_APACHE_REUSE_PASS first=" + first.process.pid() + '/' + oldSocket
                        + " second=" + second.process.pid() + '/' + newSocket);
            }
        }
    }

    private static void verifyInputs() throws Exception {
        assertOrigin(NativeProviderFactory.class, "p04.provider.classes");
        assertOrigin(ApacheDefinition__NativeProvider.class, "p04.test.classes");
        assertOrigin(Page.class, "p04.test.classes");
        assertOrigin(Row.class, "p04.test.classes");
        assertOrigin(Pojo.class, "p04.test.classes");
        assertOrigin(ApachePojoContract.class, "p04.test.classes");
        Path runtime = assertOrigin(NativeDubboBridge.class, "p04.runtime.jar");
        assertHash(runtime, "p04.runtime.sha256");
        Path nativeLibrary = Path.of(required("trackA.native.path")).toRealPath();
        assertHash(nativeLibrary, "trackA.native.sha256");
        assertTrue(Files.isSameFile(nativeLibrary, Path.of(required("reactor.dubbo.native.path"))),
                "The sealed native input must be the explicit loader input");
    }

    private static int freePort() throws Exception {
        try (var free = new ServerSocket(0)) { return free.getLocalPort(); }
    }

    private static NativeProviderFactory.Running start(int port, Service service) {
        var options = new NativeProviderFactory.Options(port, 1, 1, 2, 256 * 1024, 3000, 3000, 32);
        var binding = new NativeProviderBinding<>(new ApachePojoContract(), service,
                PlainDubboProvider.ServiceExecutionConfig.bounded(1));
        return NativeProviderFactory.start(options, List.of(binding), null);
    }

    private static void assertClean(NativeProviderFactory.Running provider) {
        assertEquals(0, provider.activeCodecContexts());
        assertEquals(0, gauge("providerInFlight"));
        assertEquals(0, gauge("providerOutputHandles"));
        assertEquals(0, gauge("nativeResponseHandles"));
        assertEquals(0, gauge("providerActiveConnections"));
        assertEquals(0, gauge("providerWireBytesUsed"));
        assertEquals(0, gauge("providerConnectionAdmissionUsed"));
        assertEquals(0, gauge("providerResponseAdmissionUsed"));
        System.out.println("P04_APACHE_CLEANUP_PASS contexts=0 inFlight=0 outputHandles=0 responseHandles=0");
    }

    /** A fresh process is mandatory: the production registry deliberately forbids an in-JVM restart. */
    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 4 || !arguments[0].equals("--provider")) throw new IllegalArgumentException("provider arguments");
        verifyInputs();
        int port = Integer.parseInt(arguments[1]);
        String generation = arguments[2];
        Path directory = Path.of(arguments[3]);
        var calls = new AtomicInteger();
        NativeProviderFactory.Running provider = start(port, new Service(calls, generation));
        try (provider; var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            publish(directory.resolve("ready"), generation + ProcessHandle.current().pid());
            assertEquals("STOP", input.readLine(), "Owner-controlled graceful shutdown required");
        }
        assertClean(provider);
        publish(directory.resolve("closed"), "calls=" + calls.get());
    }

    private static void publish(Path path, String value) throws Exception {
        Path temporary = path.resolveSibling(path.getFileName() + ".tmp");
        Files.writeString(temporary, value, StandardCharsets.UTF_8);
        Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE);
    }

    private static ProviderProcess providerProcess(int port, String generation, Path evidence) throws Exception {
        Path directory = Files.createDirectory(evidence.resolve(generation.replace(":", "")));
        var command = new ArrayList<String>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        for (String property : List.of("p04.provider.classes", "p04.test.classes", "p04.runtime.jar",
                "p04.runtime.sha256", "trackA.native.path", "trackA.native.sha256", "reactor.dubbo.native.path")) {
            command.add("-D" + property + '=' + required(property));
        }
        command.addAll(List.of("-cp", System.getProperty("java.class.path"), ApacheConsumerCompatibilityTest.class.getName(),
                "--provider", Integer.toString(port), generation, directory.toString()));
        Process process = new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(directory.resolve("provider.log").toFile()).start();
        var owner = new ProviderProcess(process, directory);
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (!Files.exists(directory.resolve("ready")) && process.isAlive() && System.nanoTime() < deadline) {
                process.waitFor(50, TimeUnit.MILLISECONDS);
            }
            assertTrue(Files.exists(directory.resolve("ready")), "Provider readiness: " + directory);
            assertTrue(process.isAlive(), "Provider exited after readiness: " + directory);
            assertEquals(generation + process.pid(), Files.readString(directory.resolve("ready")));
            return owner;
        } catch (Exception | Error failure) {
            try { owner.close(); } catch (Exception | Error cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    private static final class ProviderProcess implements AutoCloseable {
        final Process process;
        final Path directory;
        final BufferedWriter commands;
        ProviderProcess(Process process, Path directory) {
            this.process = process;
            this.directory = directory;
            commands = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8));
        }
        void stop(int calls) throws Exception {
            commands.write("STOP\n");
            commands.flush();
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), "Provider shutdown deadline: " + directory);
            assertEquals(0, process.exitValue(), "Provider failed: " + directory);
            assertEquals("calls=" + calls, Files.readString(directory.resolve("closed")), "No business replay across reconnect");
        }
        @Override public void close() throws Exception {
            try {
                if (process.isAlive()) {
                    try { commands.write("STOP\n"); commands.flush(); }
                    finally {
                        if (!awaitExit(10)) {
                            process.destroyForcibly();
                            assertTrue(awaitExit(5), "Owned provider process must terminate");
                        }
                    }
                }
            } finally {
                commands.close();
            }
        }
        private boolean awaitExit(int seconds) {
            boolean interrupted = Thread.interrupted();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            try {
                while (process.isAlive()) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) return false;
                    try { process.waitFor(remaining, TimeUnit.NANOSECONDS); }
                    catch (InterruptedException timeoutInterrupt) { interrupted = true; }
                }
                return true;
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
    }

    private static String awaitConnection(Process provider, int port) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        do {
            Set<String> sockets = connectionSockets(provider, port);
            assertTrue(sockets.size() <= 1, "One configured Apache connection: " + sockets);
            if (sockets.size() == 1) return sockets.iterator().next();
            assertTrue(provider.isAlive(), "Provider exited while awaiting Apache reconnect");
            provider.waitFor(50, TimeUnit.MILLISECONDS);
        } while (System.nanoTime() < deadline);
        return fail("Apache transport did not reconnect within 15 seconds; no business call was retried");
    }

    private static String awaitRecoveredConnection(Consumer consumer, Process provider, int port) throws Exception {
        var cluster = assertInstanceOf(ClusterInvoker.class, consumer.reference.getInvoker());
        var directory = assertInstanceOf(AbstractDirectory.class, cluster.getDirectory());
        // Apache's default reconnect tick can be 60s, followed by directory recovery. No business retry.
        long deadline = System.nanoTime() + Duration.ofSeconds(75).toNanos();
        do {
            assertTrue(provider.isAlive(), "Provider exited while awaiting Apache recovery");
            Set<String> sockets = connectionSockets(provider, port);
            assertTrue(sockets.size() <= 1, "One configured Apache connection: " + sockets);
            if (sockets.size() == 1 && directory.getValidInvokers().size() == 1
                    && directory.getInvokersToReconnect().isEmpty()) {
                System.out.println("P04_APACHE_RECOVERY_READY validInvokers=1 reconnecting=0 businessRetries=0");
                return sockets.iterator().next();
            }
            provider.waitFor(50, TimeUnit.MILLISECONDS);
        } while (System.nanoTime() < deadline);
        return fail("Apache default reconnect/directory recovery exceeded 75s: " + directory);
    }

    private static String connection(Process provider, int port) throws Exception {
        Set<String> sockets = connectionSockets(provider, port);
        assertEquals(1, sockets.size(), "Exactly one established socket owned by the provider PID");
        return sockets.iterator().next();
    }

    /** Socket inode + TCP tuple, not an approximate active-connection gauge or reflective client inspection. */
    private static Set<String> connectionSockets(Process provider, int port) throws Exception {
        Path proc = Path.of("/proc", Long.toString(provider.pid()));
        var owned = new HashSet<String>();
        try (var descriptors = Files.list(proc.resolve("fd"))) {
            for (Path descriptor : descriptors.toList()) {
                try { owned.add(Files.readSymbolicLink(descriptor).toString()); }
                catch (java.nio.file.NoSuchFileException closedDescriptor) { /* Concurrent descriptor close. */ }
            }
        }
        var connections = new HashSet<String>();
        for (String table : List.of("tcp", "tcp6")) {
            Path path = proc.resolve("net").resolve(table);
            if (!Files.exists(path)) continue;
            for (String row : Files.readAllLines(path)) {
                String[] fields = row.strip().split("\\s+");
                if (fields.length < 10 || !fields[3].equals("01")) continue;
                String local = fields[1];
                if (Integer.parseInt(local.substring(local.lastIndexOf(':') + 1), 16) == port
                        && owned.contains("socket:[" + fields[9] + ']')) {
                    connections.add(fields[9] + '@' + local + '/' + fields[2]);
                }
            }
        }
        return connections;
    }

    private static SerializerFactory serializerFactory(FrameworkModel framework) {
        return framework.getBeanFactory().getOrRegisterBean(Hessian2FactoryManager.class)
                .getSerializerFactory(Thread.currentThread().getContextClassLoader());
    }

    private static Consumer consumer(int port, String group, String version) {
        FrameworkModel framework = new FrameworkModel();
        try {
            var reference = new ReferenceConfig<ApacheService>(framework.newApplication().newModule());
            reference.setApplication(new ApplicationConfig("p04-apache-consumer"));
            var registry = new RegistryConfig();
            registry.setAddress(RegistryConfig.NO_AVAILABLE);
            reference.setRegistry(registry);
            reference.setInterface(ApacheService.class);
            reference.setGroup(group);
            reference.setVersion(version);
            reference.setUrl("dubbo://127.0.0.1:" + port + '/' + ApacheService.class.getName());
            reference.setCheck(false);
            reference.setInjvm(false);
            reference.setConnections(1);
            reference.setTimeout(2000);
            reference.setRetries(0);
            reference.setCluster("failfast");
            reference.setParameters(Map.of("serialization", "hessian2"));
            return new Consumer(reference, framework);
        } catch (RuntimeException | Error failure) {
            framework.destroy();
            throw failure;
        }
    }

    private record Consumer(ReferenceConfig<ApacheService> reference, FrameworkModel framework)
            implements AutoCloseable {
        @Override public void close() {
            try { reference.destroy(); } finally { framework.destroy(); }
        }
    }

    private static long gauge(String name) {
        String metrics = NativeDubboBridge.metricsJson();
        var matcher = Pattern.compile("\"" + Pattern.quote(name) + "\":([0-9]+)(?=[,}])").matcher(metrics);
        assertTrue(matcher.find(), metrics);
        long value = Long.parseLong(matcher.group(1));
        assertFalse(matcher.find(), "Duplicate gauge: " + name);
        return value;
    }

    private static Path assertOrigin(Class<?> type, String property) throws Exception {
        Path actual = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toRealPath();
        assertEquals(Path.of(required(property)).toRealPath(), actual, type.getName());
        System.out.println("P04_ORIGIN " + type.getName() + '=' + actual);
        return actual;
    }

    private static void assertHash(Path path, String property) throws Exception {
        assertTrue(Files.isRegularFile(path), "Expected sealed input: " + path);
        String expected = required(property);
        assertTrue(expected.matches("[a-fA-F0-9]{64}"), "Expected SHA-256: " + property);
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[16384];
            for (int count; (count = input.read(buffer)) != -1;) digest.update(buffer, 0, count);
        }
        String actual = HexFormat.of().formatHex(digest.digest());
        assertEquals(expected.toLowerCase(java.util.Locale.ROOT), actual, path.toString());
        System.out.println("P04_SHA256 " + path + '=' + actual);
    }

    private static String required(String property) {
        String value = System.getProperty(property);
        assertNotNull(value, "Pass explicit -D" + property + "; this proof never skips");
        assertFalse(value.isBlank(), property);
        return value;
    }

    public interface ScalarService {
        String echo(String value);
        byte[] binary(byte[] value);
        Character character(Character value);
        List<String> strings(List<String> value);
        void signal(String value);
        String fail(String value);
    }

    public interface ApacheService extends ScalarService { Pojo page(Pojo value); }
    public static final class Pojo implements Serializable {
        private static final long serialVersionUID = 1L;
        public String text;
        public Integer count;
        public Pojo() {}
        public Pojo(String text, Integer count) { this.text = text; this.count = count; }
    }

    public enum State { NEW, ACTIVE }
    public record Row(String text, Long id, State state) implements Serializable {}
    public record Page(List<Row> rows, Map<String, Integer> counts, byte flag, char letter, double amount)
            implements Serializable {}

    private record Service(AtomicInteger calls, String generation) implements ApacheService {
        @Override public String echo(String value) { calls.incrementAndGet(); return generation.isEmpty() ? value : generation + value; }
        @Override public byte[] binary(byte[] value) { calls.incrementAndGet(); return value; }
        @Override public Character character(Character value) { calls.incrementAndGet(); return value; }
        @Override public List<String> strings(List<String> value) { calls.incrementAndGet(); return value; }
        @Override public void signal(String value) { calls.incrementAndGet(); }
        @Override public String fail(String value) {
            calls.incrementAndGet();
            throw new IllegalStateException("p04-business:" + value);
        }
        @Override public Pojo page(Pojo value) { calls.incrementAndGet(); return value; }
    }
}

@GenerateNativeProvider(service = ApacheConsumerCompatibilityTest.ScalarService.class,
        group = "p04-apache", version = "1.0.0")
final class ApacheDefinition {}
