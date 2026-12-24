package systems.zlink.framework.testsupport;

import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * Runs a test fixture's {@code main} in a child JVM and returns its output.
 *
 * <p>The child writes UTF-8 with an English locale so the parent reads the same bytes on every
 * platform locale.
 */
public final class ChildJvm {
    private ChildJvm() {}

    /**
     * Runs the fixture with TLAB disabled, so each allocation is one event and counts are exact.
     *
     * <p>The JVM only interprets. Before it compiles a method it creates every string constant of
     * the class on the calling thread, which a recording attributes to the measured code.
     */
    public static void runInAllocationJvm(Class<?> fixture, String... args) throws Exception {
        runInJvm(
                fixture,
                List.of(
                        "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"),
                        "-Xint",
                        "-XX:-UseTLAB",
                        "-XX:ActiveProcessorCount=2",
                        "-XX:FlightRecorderOptions=stackdepth=128"),
                args);
    }

    public static String runInJvm(Class<?> fixture, List<String> jvmOptions, String... args)
            throws Exception {
        return runInJvm(0, fixture, jvmOptions, args);
    }

    /** Runs a fixture that ends with {@code expectedExit}, for example 143 after SIGTERM. */
    public static String runInJvm(
            int expectedExit, Class<?> fixture, List<String> jvmOptions, String... args)
            throws Exception {
        var classpath = new LinkedHashSet<String>();
        for (ClassLoader loader = fixture.getClassLoader();
                loader != null;
                loader = loader.getParent()) {
            if (loader instanceof URLClassLoader urls) {
                for (var url : urls.getURLs()) classpath.add(Path.of(url.toURI()).toString());
            }
        }
        classpath.addAll(
                List.of(System.getProperty("java.class.path").split(java.io.File.pathSeparator)));
        var command = new ArrayList<String>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.addAll(
                List.of(
                        "--enable-native-access=ALL-UNNAMED",
                        "-Dfile.encoding=UTF-8",
                        "-Dstdout.encoding=UTF-8",
                        "-Dstderr.encoding=UTF-8",
                        "-Dsun.stdout.encoding=UTF-8",
                        "-Dsun.stderr.encoding=UTF-8",
                        "-Duser.language=en",
                        "-Duser.country=US"));
        command.addAll(jvmOptions);
        command.addAll(
                List.of(
                        "-cp",
                        String.join(java.io.File.pathSeparator, classpath),
                        fixture.getName()));
        command.addAll(List.of(args));
        Path output = Files.createTempFile("zlink-child-jvm-", ".log");
        try {
            var process =
                    new ProcessBuilder(command)
                            .redirectErrorStream(true)
                            .redirectOutput(output.toFile())
                            .start();
            int exit = process.waitFor();
            String log = Files.readString(output, StandardCharsets.UTF_8);
            System.out.print(log);
            if (exit != expectedExit)
                throw new AssertionError(
                        "child JVM exited with " + exit + System.lineSeparator() + log);
            return log;
        } finally {
            Files.deleteIfExists(output);
        }
    }
}
