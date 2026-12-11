package systems.zlink.framework.locations.postgresql;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.postgresql.Driver;
import org.postgresql.PGProperty;

import systems.zlink.framework.locationprovider.internal.StoreLifetimeTestAccess;
import systems.zlink.framework.locationprovider.internal.ZLinkStoreOperationLifetime;
import systems.zlink.framework.locations.contract.WriteResponseProxy;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

final class PostgresqlTestDatabase implements AutoCloseable {
    private final String url;
    private final String schema;
    static final String NAMESPACE = "test";
    static final long INITIAL_STORE_NOW = 1000;
    static final Duration WAIT = Duration.ofSeconds(5);
    private final Connection control;

    PostgresqlTestDatabase() throws SQLException {
        this(schemaName());
    }

    static String schemaName() {
        String test =
                StackWalker.getInstance()
                        .walk(
                                frames ->
                                        frames.filter(
                                                        frame -> {
                                                            String file = frame.getFileName();
                                                            return file != null
                                                                    && (file.endsWith("Test.java")
                                                                            || file.endsWith(
                                                                                    "ProviderContract.java")
                                                                            || file.endsWith(
                                                                                    "Test.kt"));
                                                        })
                                                .map(StackWalker.StackFrame::getMethodName)
                                                .filter(
                                                        method ->
                                                                !method.equals("<init>")
                                                                        && !method.equals(
                                                                                "openLocation")
                                                                        && !method.equals(
                                                                                "openRelocation"))
                                                .findFirst()
                                                .orElse("contract"));
        return test.substring(0, Math.min(test.length(), 24))
                + "_"
                + UUID.randomUUID().toString().replace("-", "");
    }

    /**
     * The one place every PostgreSQL-backed test (including the Kotlin contract test) decides
     * between skipping and failing: with ZLINK_REQUIRE_PG=1 (CI) a missing connection string fails.
     */
    static void requireConfigured(String connectionString) {
        boolean configured = connectionString != null && !connectionString.isBlank();
        if (!configured && "1".equals(System.getenv("ZLINK_REQUIRE_PG"))) {
            throw new AssertionError(
                    "ZLINK_REQUIRE_PG=1 but ZLINK_POSTGRESQL_CONNECTION_STRING is not set");
        }
        assumeTrue(configured, "Set ZLINK_POSTGRESQL_CONNECTION_STRING");
    }

    PostgresqlTestDatabase(String schema) throws SQLException {
        this(System.getenv("ZLINK_POSTGRESQL_CONNECTION_STRING"), schema);
    }

    PostgresqlTestDatabase(String connectionString, String schema) throws SQLException {
        requireConfigured(connectionString);
        url = jdbcUrl(connectionString);
        this.schema = schema;
        control = connect();
        try {
            execute("CREATE SCHEMA " + quotedSchema());
        } catch (SQLException failure) {
            control.close();
            throw failure;
        }
        try {
            execute(
                    """
                    CREATE TABLE %1$s.zlink_store_clock (
                      namespace text PRIMARY KEY, now_ms bigint NOT NULL, clock_revision bigint NOT NULL);
                    CREATE TABLE %1$s.zlink_location_record (
                      namespace text NOT NULL, key bytea NOT NULL, value bytea NOT NULL,
                      version bigint NOT NULL, expires_ms bigint, PRIMARY KEY (namespace, key));
                    CREATE INDEX zlink_location_record_expiry ON %1$s.zlink_location_record
                      (namespace, expires_ms) WHERE expires_ms IS NOT NULL;
                    CREATE TABLE %1$s.zlink_relocation_blob (
                      namespace text NOT NULL, reference bytea NOT NULL, payload bytea NOT NULL,
                      expires_ms bigint NOT NULL, PRIMARY KEY (namespace, reference));
                    CREATE INDEX zlink_relocation_blob_expiry ON %1$s.zlink_relocation_blob (namespace, expires_ms);
                    CREATE SEQUENCE %1$s.zlink_location_version AS bigint MINVALUE 1 NO CYCLE;
                    """
                            .formatted(quotedSchema()));
            execute(
                    "INSERT INTO "
                            + table("store_clock")
                            + " VALUES ('"
                            + NAMESPACE
                            + "', "
                            + INITIAL_STORE_NOW
                            + ", 1)");
        } catch (SQLException failure) {
            close();
            throw failure;
        }
    }

    static String jdbcUrl(String connectionString) {
        if (connectionString.startsWith("jdbc:postgresql://")) return connectionString;

        String host = null;
        String port = "";
        String database = "postgres";
        var parameters = new ArrayList<String>();
        for (String entry : connectionString.split(";")) {
            if (entry.isBlank()) continue;
            int separator = entry.indexOf('=');
            if (separator < 1) {
                throw new IllegalArgumentException(
                        "Expected a PostgreSQL connection keyword and value");
            }
            String keyword = entry.substring(0, separator).strip().toLowerCase(Locale.ROOT);
            String value = entry.substring(separator + 1).strip();
            switch (keyword) {
                case "host" -> host = value;
                case "port" -> port = ":" + value;
                case "database" -> database = value;
                case "username" ->
                        parameters.add("user=" + URLEncoder.encode(value, StandardCharsets.UTF_8));
                case "password" ->
                        parameters.add(
                                "password=" + URLEncoder.encode(value, StandardCharsets.UTF_8));
                case "ssl mode" -> {
                    if (!value.equalsIgnoreCase("Disable")) {
                        throw new IllegalArgumentException("Expected PostgreSQL SSL Mode=Disable");
                    }
                    parameters.add("sslmode=disable");
                }
                default ->
                        throw new IllegalArgumentException(
                                "Unknown PostgreSQL connection keyword: " + keyword);
            }
        }
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Set the PostgreSQL connection Host");
        }
        if (host.indexOf(':') >= 0 && !host.startsWith("[")) host = "[" + host + "]";
        String jdbc =
                "jdbc:postgresql://"
                        + host
                        + port
                        + "/"
                        + URLEncoder.encode(database, StandardCharsets.UTF_8);
        return parameters.isEmpty() ? jdbc : withParameter(jdbc, String.join("&", parameters));
    }

    static String withParameter(String url, String parameter) {
        return url + (url.contains("?") ? "&" : "?") + parameter;
    }

    record ServerAddress(String host, String address) {}

    static List<ServerAddress> serverAddresses(String url) {
        var properties = Driver.parseURL(url, null);
        var hosts = PGProperty.PG_HOST.getOrDefault(properties).split(",");
        var ports = PGProperty.PG_PORT.getOrDefault(properties).split(",");
        var addresses = new ArrayList<ServerAddress>();
        for (int i = 0; i < hosts.length; i++) {
            String host = hosts[i];
            String authority =
                    host.indexOf(':') >= 0 && !host.startsWith("[") ? "[" + host + "]" : host;
            addresses.add(new ServerAddress(host, authority + ":" + ports[i]));
        }
        return addresses;
    }

    Connection connect() throws SQLException {
        return DriverManager.getConnection(url);
    }

    String quotedSchema() {
        return "\"" + schema.replace("\"", "\"\"") + "\"";
    }

    String table(String suffix) {
        return quotedSchema() + ".zlink_" + suffix;
    }

    ZLinkPostgresqlLocationOptions options() {
        return new ZLinkPostgresqlLocationOptions()
                .setConnectionString(url)
                .setNamespace(NAMESPACE)
                .setSchema(schema);
    }

    WriteResponseProxy responseProxy() throws IOException {
        return responseProxy(InputStream::transferTo);
    }

    WriteResponseProxy responseProxy(WriteResponseProxy.ForwardRequest requests)
            throws IOException {
        var uri = URI.create(url.substring("jdbc:".length()));
        return new WriteResponseProxy(
                uri.getHost(), uri.getPort() < 0 ? 5432 : uri.getPort(), true, requests);
    }

    static final class Admission {
        private final PostgresqlStore store;
        private final ZLinkStoreOperationLifetime lifetime;

        Admission(ZLinkPostgresqlLocationStore locationStore) {
            store = locationStore.storeForTest();
            lifetime = store.lifetimeForTest();
        }

        CompletableFuture<Void> holdResponse(CompletableFuture<Void> response) {
            return lifetime.run(() -> response, failure -> failure).toCompletableFuture();
        }

        long workerSubmissions() {
            return store.workerSubmissionCountForTest();
        }

        void awaitClosed(Future<?> pending, Future<?> closing) throws Exception {
            long deadline = System.nanoTime() + WAIT.toNanos();
            do {
                if (StoreLifetimeTestAccess.isClosed(lifetime)) return;
                if (pending.isDone() || closing.isDone()) break;
                Thread.sleep(1);
            } while (System.nanoTime() - deadline < 0);
            throw new AssertionError("PostgreSQL admission did not close with the write pending");
        }
    }

    static final class QueryRequests {
        private final AtomicInteger count = new AtomicInteger();

        int count() {
            return count.get();
        }

        void forward(InputStream source, OutputStream target) throws IOException {
            byte[] bytes = new byte[8192];
            var header = ByteBuffer.allocate(1 + Integer.BYTES);
            // The proxy disables SSL and GSS. The startup packet has no message type.
            header.put((byte) 0);
            int remainingBody = 0;
            for (int filled; (filled = source.read(bytes)) >= 0; ) {
                for (int offset = 0; offset < filled; ) {
                    if (remainingBody > 0) {
                        int consumed = Math.min(remainingBody, filled - offset);
                        remainingBody -= consumed;
                        offset += consumed;
                        continue;
                    }
                    int consumed = Math.min(header.remaining(), filled - offset);
                    header.put(bytes, offset, consumed);
                    offset += consumed;
                    if (!header.hasRemaining()) {
                        header.flip();
                        byte type = header.get();
                        remainingBody = header.getInt() - Integer.BYTES;
                        if (type == 'Q' || type == 'P' || type == 'E') count.incrementAndGet();
                        header.clear();
                    }
                }
                target.write(bytes, 0, filled);
            }
        }
    }

    ZLinkPostgresqlLocationOptions proxiedOptions(WriteResponseProxy proxy) {
        var uri = URI.create(url.substring("jdbc:".length()));
        String proxied = "jdbc:postgresql://127.0.0.1:" + proxy.port() + uri.getRawPath();
        if (uri.getRawQuery() != null) proxied += "?" + uri.getRawQuery();
        return options()
                .setConnectionString(withParameter(proxied, "sslmode=disable&gssEncMode=disable"));
    }

    void advanceTo(Instant time) throws SQLException {
        execute(
                "UPDATE "
                        + table("store_clock")
                        + " SET now_ms="
                        + time.toEpochMilli()
                        + ", clock_revision=clock_revision+1 WHERE namespace='"
                        + NAMESPACE
                        + "'");
    }

    void execute(String sql) throws SQLException {
        try (var command = control.createStatement()) {
            command.execute(sql);
        }
    }

    long number(String sql) throws SQLException {
        try (var command = control.createStatement();
                var result = command.executeQuery(sql)) {
            if (!result.next()) throw new AssertionError("Expected one row");
            return result.getLong(1);
        }
    }

    void awaitActivity(String name, String event) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (number(
                        "SELECT count(*) FROM pg_stat_activity WHERE application_name='"
                                + name
                                + "' AND wait_event='"
                                + event
                                + "'")
                == 0) {
            if (System.nanoTime() >= deadline)
                throw new AssertionError("Expected PostgreSQL wait event " + event);
            Thread.sleep(10);
        }
    }

    @Override
    public void close() throws SQLException {
        try (control) {
            execute("DROP SCHEMA IF EXISTS " + quotedSchema() + " CASCADE");
        }
    }
}
