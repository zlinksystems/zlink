package systems.zlink.framework.locations.postgresql;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import static systems.zlink.framework.locations.contract.LocationProviderContract.assertStoreFailure;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;
import static systems.zlink.framework.locations.contract.LocationProviderContract.found;
import static systems.zlink.framework.locations.postgresql.PostgresqlStoreTest.*;
import static systems.zlink.framework.locations.postgresql.PostgresqlTestDatabase.NAMESPACE;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

class PostgresqlFailoverTest {
    private static final ZLinkStoreKey KEY = new ZLinkStoreKey("lease");
    private static final int PRIMARY_PORT = 35432;
    private static final int STANDBY_PORT = 35433;

    @Test
    void standbyRejectsEveryOperation() throws Exception {
        try (var pair = new Pair()) {
            var standby = pair.options(pair.standby);
            try (var location = new ZLinkPostgresqlLocationStore(standby);
                    var relocation = new ZLinkPostgresqlRelocationStore(standby)) {
                assertAllOperationsFail(location, relocation);
            }
        }
    }

    @Test
    void disconnectedSynchronousStandbyTimesOutAndCommitCanBeReconstructed() throws Exception {
        try (var pair = new Pair();
                var store = new ZLinkPostgresqlLocationStore(pair.options(pair.primary))) {
            var initial = write(store, List.of(), new ZLinkStorePut(KEY, new byte[] {1}, null));
            pair.stopStandby();
            String application = "failover-timeout-writer";
            var shortBudget =
                    pair.options(pair.primary, application)
                            .setOperationTimeout(Duration.ofMillis(750));
            try (var writer = new ZLinkPostgresqlLocationStore(shortBudget)) {
                var condition =
                        List.<ZLinkStoreCondition>of(
                                new ZLinkStoreVersionCondition(
                                        KEY, initial.putVersions().get(KEY)));
                var pending =
                        writer.write(
                                request(condition, new ZLinkStorePut(KEY, new byte[] {2}, null)),
                                null);
                var failure =
                        assertThrows(ExecutionException.class, () -> await(pending)).getCause();
                assertStoreFailure(failure);
                assertTrue(hasDeadlineCause(failure), failure::toString);
                pair.awaitRecordedCommitWait(application);
            }
            var read = found(store, KEY);
            if (initial.putVersions().get(KEY).equals(read.version())) {
                assertArrayEquals(new byte[] {1}, read.bytes());
            } else {
                assertArrayEquals(new byte[] {2}, read.bytes());
            }
        }
    }

    @Test
    void clockWriterWaitsOnlyUntilSynchronousCommitFinishes() throws Exception {
        try (var pair = new Pair();
                var store = new ZLinkPostgresqlLocationStore(pair.options(pair.primary));
                var control = DriverManager.getConnection(pair.primary);
                var sql = control.createStatement()) {
            pair.setReplayPaused(true);
            var pending =
                    store.write(
                            request(List.of(), new ZLinkStorePut(KEY, new byte[] {1}, null)), null);
            pair.awaitCommitWait();
            sql.execute("SET statement_timeout='150ms'");
            String advance =
                    "UPDATE "
                            + pair.schema
                            + ".zlink_store_clock SET now_ms=2000, "
                            + "clock_revision=clock_revision+1 WHERE namespace='"
                            + NAMESPACE
                            + "'";
            var timedOut = assertThrows(SQLException.class, () -> sql.executeUpdate(advance));
            assertEquals("57014", timedOut.getSQLState());
            pair.setReplayPaused(false);
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(pending));
            sql.execute("SET statement_timeout=0");
            assertEquals(1, sql.executeUpdate(advance));
            assertEquals(java.time.Instant.ofEpochMilli(2000), found(store, KEY).storeNow());
        }
    }

    @Test
    void primaryLossDuringCommitReturnsFailureAndPromotedReadReconstructsOutcome()
            throws Exception {
        try (var pair = new Pair();
                var store = new ZLinkPostgresqlLocationStore(pair.options(pair.primary))) {
            var initial = write(store, List.of(), new ZLinkStorePut(KEY, new byte[] {1}, null));
            pair.setReplayPaused(true);
            var request =
                    request(
                            List.of(
                                    new ZLinkStoreVersionCondition(
                                            KEY, initial.putVersions().get(KEY))),
                            new ZLinkStorePut(KEY, new byte[] {2}, null));
            var pending = store.write(request, null);
            pair.awaitCommitWait();
            pair.stopPrimary();
            failed(pending);
            pair.setReplayPaused(false);
            pair.promote();
            try (var promoted = new ZLinkPostgresqlLocationStore(pair.options(pair.standby))) {
                var read = found(promoted, KEY);
                // The WAL receiver may or may not have received the unacknowledged commit.
                if (read.version().equals(initial.putVersions().get(KEY))) {
                    assertArrayEquals(new byte[] {1}, read.bytes());
                } else {
                    assertArrayEquals(new byte[] {2}, read.bytes());
                }
            }
        }
    }

    @Test
    void promotionPreservesAcknowledgedBytesVersionAndSequence() throws Exception {
        try (var pair = new Pair();
                var store = new ZLinkPostgresqlLocationStore(pair.options(pair.primary))) {
            var old =
                    write(
                            store,
                            List.of(),
                            new ZLinkStorePut(KEY, new byte[] {7, -1}, Duration.ofSeconds(2)));
            var acknowledged = found(store, KEY);
            pair.stopPrimary();
            pair.promote();
            try (var promoted = new ZLinkPostgresqlLocationStore(pair.options(pair.standby))) {
                var read = found(promoted, KEY);
                assertEquals(acknowledged.version(), read.version());
                assertEquals(acknowledged.expiresAt(), read.expiresAt());
                assertArrayEquals(acknowledged.bytes(), read.bytes());
                var condition =
                        List.<ZLinkStoreCondition>of(
                                new ZLinkStoreVersionCondition(KEY, old.putVersions().get(KEY)));
                var next = write(promoted, condition, new ZLinkStorePut(KEY, new byte[] {9}, null));
                assertNotEquals(read.version(), next.putVersions().get(KEY));
                assertInstanceOf(
                        ZLinkStoreWriteConflict.class,
                        await(
                                promoted.write(
                                        request(
                                                condition,
                                                new ZLinkStorePut(KEY, new byte[0], null)),
                                        null)));
            }
        }
    }

    private static final class Pair implements AutoCloseable {
        private static final int OBSERVATION_SQL_SECONDS = 2;
        private static final String WRITER_APPLICATION = "failover-writer";
        private final String container;
        private final String directory = "/tmp/zlink-failover-" + UUID.randomUUID();
        final String primary;
        final String standby;
        final String schema = PostgresqlTestDatabase.schemaName().toLowerCase(Locale.ROOT);

        Pair() throws Exception {
            container = System.getenv("ZLINK_POSTGRESQL_FAILOVER_CONTAINER");
            assumeTrue(
                    "1".equals(System.getenv("ZLINK_POSTGRESQL_FAILOVER_TEST")),
                    "Enable the dedicated PostgreSQL failover fixture");
            primary =
                    PostgresqlTestDatabase.jdbcUrl(
                            requiredEnvironment("ZLINK_POSTGRESQL_PRIMARY_CONNECTION_STRING"));
            standby =
                    PostgresqlTestDatabase.jdbcUrl(
                            requiredEnvironment("ZLINK_POSTGRESQL_STANDBY_CONNECTION_STRING"));
            if (container == null || container.isBlank())
                throw new IllegalArgumentException("Set ZLINK_POSTGRESQL_FAILOVER_CONTAINER");
            int primaryPort = URI.create(primary.substring("jdbc:".length())).getPort();
            int standbyPort = URI.create(standby.substring("jdbc:".length())).getPort();
            if (primaryPort < 1 || standbyPort < 1 || primaryPort == standbyPort)
                throw new IllegalArgumentException(
                        "Specify distinct failover ports in the JDBC URLs");
            String gateway =
                    docker(
                            "inspect",
                            "-f",
                            "{{range .NetworkSettings.Networks}}{{.Gateway}}{{end}}",
                            container);
            try {
                postgres("mkdir", directory);
                postgres(
                        "initdb",
                        "-D",
                        directory + "/primary",
                        "-A",
                        "trust",
                        "--no-locale",
                        "-E",
                        "UTF8");
                postgres(
                        "sh",
                        "-ec",
                        "printf '%s\\n' \"$2\" >> \"$1/pg_hba.conf\"",
                        "hba",
                        directory + "/primary",
                        "host all postgres " + gateway + "/32 trust");
                start("primary", PRIMARY_PORT);
                postgres(
                        "pg_basebackup",
                        "-h",
                        "localhost",
                        "-p",
                        Integer.toString(PRIMARY_PORT),
                        "-U",
                        "postgres",
                        "-D",
                        directory + "/standby",
                        "-R",
                        "-X",
                        "stream");
                start("standby", STANDBY_PORT);
                try (var connection = connect(primary);
                        var command = connection.createStatement()) {
                    command.execute("ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (*)'");
                    command.execute("SELECT pg_reload_conf()");
                }
                awaitQuery(
                        primary,
                        "SELECT count(*) FROM pg_stat_replication WHERE sync_state='sync'");
                try (var db = new PostgresqlTestDatabase(primary, schema + "_seed")) {
                    db.execute("ALTER SCHEMA " + db.quotedSchema() + " RENAME TO " + schema);
                }
            } catch (Exception failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private static String requiredEnvironment(String name) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) throw new IllegalArgumentException("Set " + name);
            return value;
        }

        ZLinkPostgresqlLocationOptions options(String endpoint) {
            return options(endpoint, WRITER_APPLICATION);
        }

        ZLinkPostgresqlLocationOptions options(String endpoint, String application) {
            return new ZLinkPostgresqlLocationOptions()
                    .setConnectionString(
                            PostgresqlTestDatabase.withParameter(
                                    endpoint, "ApplicationName=" + application))
                    .setSchema(schema)
                    .setNamespace(NAMESPACE);
        }

        private static Connection connect(String endpoint) throws SQLException {
            return DriverManager.getConnection(endpoint);
        }

        private void start(String name, int port) throws Exception {
            postgres(
                    "pg_ctl",
                    "-D",
                    directory + "/" + name,
                    "-l",
                    directory + "/" + name + ".log",
                    "-o",
                    "-p "
                            + port
                            + " -c listen_addresses=* -c synchronous_commit=remote_apply"
                            + " -c log_min_error_statement=warning -c log_line_prefix='[%a %p] '",
                    "-w",
                    "start");
        }

        private void stop(String name) throws Exception {
            postgres("pg_ctl", "-D", directory + "/" + name, "-m", "immediate", "-w", "stop");
        }

        void stopPrimary() throws Exception {
            stop("primary");
        }

        void stopStandby() throws Exception {
            stop("standby");
        }

        void promote() throws Exception {
            postgres("pg_ctl", "-D", directory + "/standby", "-w", "promote");
        }

        void setReplayPaused(boolean pause) throws Exception {
            try (var connection = connect(standby);
                    var command = connection.createStatement()) {
                command.execute(
                        pause ? "SELECT pg_wal_replay_pause()" : "SELECT pg_wal_replay_resume()");
            }
            if (pause)
                awaitQuery(standby, "SELECT (pg_get_wal_replay_pause_state()='paused')::int");
        }

        void awaitCommitWait() throws Exception {
            awaitQuery(
                    primary,
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name='%s'"
                                    .formatted(WRITER_APPLICATION)
                            + " AND wait_event='SyncRep' AND query='COMMIT'");
        }

        void awaitRecordedCommitWait(String application) throws Exception {
            // A cancelled SyncRep wait logs the triggering statement and survives the write.
            awaitQuery(
                    primary,
                    """
                    SELECT (pg_read_file('%s/primary.log') ~
                        '\\[%s ([0-9]+)\\] WARNING:  canceling wait for synchronous replication[^\\n]*\\n.*\\[%s \\1\\] STATEMENT:  COMMIT(\\n|$)')::int
                    """
                            .formatted(directory, application, application));
        }

        private static void awaitQuery(String endpoint, String query) throws Exception {
            String observed =
                    PostgresqlTestDatabase.withParameter(
                            endpoint,
                            "connectTimeout="
                                    + OBSERVATION_SQL_SECONDS
                                    + "&socketTimeout="
                                    + OBSERVATION_SQL_SECONDS);
            try (var connection = connect(observed);
                    var statement = connection.createStatement()) {
                statement.setQueryTimeout(OBSERVATION_SQL_SECONDS);
                awaitQuery(statement, query);
            }
        }

        private static void awaitQuery(Statement statement, String query) throws Exception {
            long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
            do {
                try (var rows = statement.executeQuery(query)) {
                    if (rows.next() && rows.getLong(1) > 0) return;
                }
                Thread.sleep(10);
            } while (System.nanoTime() - deadline < 0);
            fail("PostgreSQL did not reach the expected replication state");
        }

        private void postgres(String... args) throws Exception {
            var command = new ArrayList<>(List.of("exec", "--user", "postgres", container));
            command.addAll(List.of(args));
            docker(command.toArray(String[]::new));
        }

        private static String docker(String... args) throws Exception {
            var command = new ArrayList<>(List.of("docker"));
            command.addAll(List.of(args));
            var process = new ProcessBuilder(command).redirectErrorStream(true).start();
            if (!process.waitFor(30, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new AssertionError("PostgreSQL test process timed out");
            }
            var output =
                    new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8)
                            .trim();
            if (process.exitValue() != 0) throw new IllegalStateException(output);
            return output;
        }

        @Override
        public void close() throws Exception {
            postgres(
                    "sh",
                    "-ec",
                    """
                    for role in standby primary; do
                        if [ -f "$1/$role/postmaster.pid" ]; then
                            pg_ctl -D "$1/$role" -m immediate -w stop
                        fi
                    done
                    rm -rf -- "$1"
                    """,
                    "cleanup",
                    directory);
        }
    }
}
