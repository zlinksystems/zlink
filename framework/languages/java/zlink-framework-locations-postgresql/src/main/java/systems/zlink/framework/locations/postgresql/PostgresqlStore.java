package systems.zlink.framework.locations.postgresql;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.validateNamespace;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.validateUtf8;
import static systems.zlink.framework.locations.postgresql.PostgresqlStorageFormat.*;

import org.postgresql.Driver;
import org.postgresql.PGConnection;

import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locations.postgresql.internal.PostgresqlConnect;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class PostgresqlStore {
    // Four workers leave ordinary operations runnable with four pinned scan connections.
    private static final int WORKERS = 4;
    private static final int POOL_CAPACITY = WORKERS + MAX_SNAPSHOTS;
    static final String PRIMARY =
            "NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'";

    final String namespace;
    final byte[] namespaceBytes;
    final String clock;
    final String records;
    final String blobs;
    final String versions;
    final ScheduledThreadPoolExecutor maintenance;

    private final String endpoint;
    private final Properties properties;
    private final long timeoutNanos;
    private final ThreadPoolExecutor workers;
    private final PostgresqlOperationLifetime lifetime;
    private final Set<Connection> connections = new HashSet<>();
    private final ArrayDeque<Connection> idle = new ArrayDeque<>();

    PostgresqlStore(ZLinkPostgresqlLocationOptions options) {
        this(options, () -> {});
    }

    PostgresqlStore(ZLinkPostgresqlLocationOptions options, Runnable clearSnapshots) {
        if (options == null
                || options.connectionString() == null
                || options.connectionString().isBlank()
                || options.operationTimeout() == null
                || options.operationTimeout().isZero()
                || options.operationTimeout().isNegative()) {
            throw new IllegalArgumentException("Invalid PostgreSQL Store options");
        }
        namespaceBytes = validateNamespace(options.namespace());
        namespace = options.namespace();
        String schema =
                "\"" + text(options.schema(), Integer.MAX_VALUE).replace("\"", "\"\"") + "\"";
        clock = schema + ".zlink_store_clock";
        records = schema + ".zlink_location_record";
        blobs = schema + ".zlink_relocation_blob";
        versions = schema + ".zlink_location_version";
        String url = options.connectionString();
        if (!url.startsWith("jdbc:postgresql:")
                || (properties = Driver.parseURL(url, null)) == null) {
            throw new IllegalArgumentException("Invalid PostgreSQL JDBC connection string");
        }
        endpoint = url.split("\\?", 2)[0];
        timeoutNanos = TimeUnit.NANOSECONDS.convert(options.operationTimeout());
        ThreadFactory factory = Thread.ofPlatform().daemon().name("zlink-postgresql-", 0).factory();
        workers =
                new ThreadPoolExecutor(
                        WORKERS,
                        WORKERS,
                        0,
                        TimeUnit.SECONDS,
                        new LinkedBlockingQueue<>(),
                        factory);
        maintenance = new ScheduledThreadPoolExecutor(1, factory);
        maintenance.setRemoveOnCancelPolicy(true);
        maintenance.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        lifetime =
                new PostgresqlOperationLifetime(
                        () ->
                                CompletableFuture.runAsync(
                                        () -> release(clearSnapshots), Thread::startVirtualThread));
    }

    private static String text(String value, int maximum) {
        validateUtf8(value, maximum, false);
        if (value.indexOf(0) >= 0)
            throw new IllegalArgumentException("Invalid PostgreSQL Store option");
        return value;
    }

    static IOException failure() {
        return failure(null);
    }

    private static IOException failure(Throwable cause) {
        return new IOException("PostgreSQL Store failure", cause);
    }

    @FunctionalInterface
    interface Work<T> {
        T run(Operation operation) throws IOException, SQLException;
    }

    @FunctionalInterface
    interface ConnectedWork<T> {
        T run(Operation operation, Connection connection) throws IOException, SQLException;
    }

    @FunctionalInterface
    interface Read<T> {
        T read(ResultSet rows) throws SQLException, IOException;
    }

    <T> CompletionStage<T> run(ZLinkStoreCancellation cancellation, ConnectedWork<T> work) {
        return submit(
                cancellation,
                operation -> {
                    var connection = acquire(operation);
                    try {
                        return work.run(operation, connection);
                    } finally {
                        release(connection, operation);
                    }
                });
    }

    <T> CompletionStage<T> submit(ZLinkStoreCancellation cancellation, Work<T> work) {
        return lifetime.run(
                () -> {
                    var operation = new Operation(cancellation);
                    var result = new CompletableFuture<T>();
                    workers.execute(
                            () -> {
                                T value = null;
                                Throwable error = null;
                                try {
                                    try {
                                        operation.check();
                                        value = work.run(operation);
                                        operation.check();
                                    } catch (SQLException sqlFailure) {
                                        // JDBC's network timeout uses the remaining operation
                                        // budget.
                                        operation.check();
                                        throw failure();
                                    }
                                } catch (IOException | RuntimeException | Error failure) {
                                    error = failure;
                                } finally {
                                    operation.timeout.cancel(false);
                                }
                                if (error == null) result.complete(value);
                                else result.completeExceptionally(error);
                            });
                    return result;
                },
                failure -> failure);
    }

    Connection acquire(Operation operation) throws IOException, SQLException {
        operation.check();
        synchronized (this) {
            if (!idle.isEmpty()) return idle.removeFirst();
            if (connections.size() >= POOL_CAPACITY) throw failure();
        }
        var configured = (Properties) properties.clone();
        String seconds = Integer.toString(operation.seconds());
        configured.setProperty("connectTimeout", seconds);
        configured.setProperty("socketTimeout", seconds);
        // The cancel signal runs on the single maintenance thread, so a dead server must not hold
        // it for the driver default of 10 s while other operations' deadlines wait behind it.
        configured.setProperty("cancelSignalTimeout", "1");
        // A positive loginTimeout makes pgJDBC connect on another thread, but PostgresqlConnect
        // hands its factory the attempt through a ThreadLocal of the calling thread. The deadline
        // is enforced by connectTimeout and PostgresqlConnect.abort instead.
        configured.setProperty("loginTimeout", "0");
        configured.setProperty("autosave", "never");
        // Unnamed statements keep the planner on the actual parameter values; a named statement
        // switches to a cached generic plan after five executions on a pooled connection.
        configured.setProperty("prepareThreshold", "0");
        // Parse the URL before applying the deadline so its properties cannot override the limits.
        var attempt = new PostgresqlConnect(configured);
        synchronized (operation) {
            operation.check();
            operation.connecting = attempt;
        }
        Connection connection = null;
        boolean registered = false;
        try {
            connection = attempt.open(endpoint, configured);
            synchronized (this) {
                operation.check();
                connections.add(connection);
                registered = true;
            }
            checkPrimary(operation, connection);
            return connection;
        } catch (SQLException | IOException | RuntimeException error) {
            if (registered) {
                discard(connection);
            } else if (connection != null) {
                try {
                    shutdownConnection(connection);
                } catch (SQLException cleanupFailure) {
                    // The original operation failure is reported by the worker.
                }
            }
            throw error;
        } finally {
            synchronized (operation) {
                operation.connecting = null;
            }
        }
    }

    void release(Connection connection, Operation operation) {
        release(connection, operation, false);
    }

    static void beginWrite(Connection connection) throws SQLException {
        connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
        connection.setAutoCommit(false);
    }

    void release(Connection connection, Operation operation, boolean snapshot) {
        try {
            if (operation.remaining() > 0 && !connection.isClosed()) {
                if (!connection.getAutoCommit()) {
                    connection.setNetworkTimeout(Runnable::run, operation.millis());
                    connection.rollback();
                    connection.setAutoCommit(true);
                    if (snapshot)
                        connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                }
                synchronized (this) {
                    idle.addLast(connection);
                    return;
                }
            }
        } catch (SQLException cleanupFailure) {
            // A connection whose transaction could not be reset cannot return to the pool.
        }
        discard(connection);
    }

    void discard(Connection connection) {
        synchronized (this) {
            if (!connections.remove(connection)) return;
            idle.remove(connection);
        }
        try {
            shutdownConnection(connection);
        } catch (SQLException closedConnection) {
            // The connection has already left the pool.
        }
    }

    private static void shutdownConnection(Connection connection) throws SQLException {
        try (connection) {
            connection.abort(Runnable::run);
        }
    }

    void close() {
        lifetime.close();
    }

    private void release(Runnable clearSnapshots) {
        workers.shutdown();
        awaitTermination(workers);
        Throwable failure = null;
        try {
            clearSnapshots.run();
        } catch (RuntimeException | Error error) {
            failure = error;
        } finally {
            maintenance.shutdown();
            awaitTermination(maintenance);
        }
        try {
            for (Connection connection : connections) {
                try {
                    shutdownConnection(connection);
                } catch (SQLException | RuntimeException | Error error) {
                    Throwable published = error instanceof SQLException ? failure() : error;
                    if (failure == null) failure = published;
                    else if (failure != published) failure.addSuppressed(published);
                }
            }
        } finally {
            connections.clear();
            idle.clear();
        }
        if (failure != null) throw new CompletionException(failure);
    }

    private static void awaitTermination(ThreadPoolExecutor executor) {
        boolean interrupted = false;
        try {
            while (!executor.isTerminated()) {
                try {
                    executor.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
                } catch (InterruptedException interruption) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    void checkPrimary(Operation operation, Connection connection) throws IOException, SQLException {
        if (!operation.query(
                connection, "SELECT " + PRIMARY, rows -> rows.next() && rows.getBoolean(1))) {
            discard(connection);
            throw failure();
        }
    }

    long now(Operation operation, Connection connection, boolean share, boolean primary)
            throws IOException, SQLException {
        return operation.query(
                connection,
                "SELECT now_ms FROM "
                        + clock
                        + " WHERE namespace=?"
                        + (primary ? " AND " + PRIMARY : "")
                        + (share ? " FOR SHARE" : ""),
                rows -> {
                    if (!rows.next()) throw failure();
                    long observed = rows.getLong(1);
                    time(observed);
                    return observed;
                },
                namespace);
    }

    final class Operation {
        final long started = System.nanoTime();
        private final ZLinkStoreCancellation cancellation;
        private boolean retrying;
        private Statement active;
        private PostgresqlConnect connecting;
        private final ScheduledFuture<?> timeout;

        Operation(ZLinkStoreCancellation cancellation) {
            this.cancellation = cancellation;
            timeout = maintenance.schedule(this::cancelActive, remaining(), TimeUnit.NANOSECONDS);
        }

        long remaining() {
            return timeoutNanos - (System.nanoTime() - started);
        }

        boolean cancelled() {
            return cancellation != null && cancellation.isCancellationRequested();
        }

        void check() throws IOException {
            if (cancelled()) {
                if (retrying) throw failure(new CancellationException());
                throw new CancellationException();
            }
            if (remaining() <= 0) throw failure(new TimeoutException());
        }

        void retry() throws IOException {
            retrying = true;
            check();
        }

        int millis() {
            return (int) Math.clamp(Math.ceilDiv(remaining(), 1_000_000), 1, Integer.MAX_VALUE);
        }

        int seconds() {
            return Math.ceilDiv(millis(), 1000);
        }

        <T> T query(Connection connection, String sql, Read<T> read, Object... args)
                throws IOException, SQLException {
            return query(connection, sql, 0, read, args);
        }

        <T> T query(Connection connection, String sql, int fetchSize, Read<T> read, Object... args)
                throws IOException, SQLException {
            return command(
                    connection,
                    sql,
                    statement -> {
                        statement.setFetchSize(fetchSize);
                        try (var rows = statement.executeQuery()) {
                            return read.read(rows);
                        }
                    },
                    args);
        }

        int execute(Connection connection, String sql, Object... args)
                throws IOException, SQLException {
            return command(connection, sql, PreparedStatement::executeUpdate, args);
        }

        private <T> T command(Connection connection, String sql, Command<T> work, Object[] args)
                throws IOException, SQLException {
            check();
            try (var statement = connection.prepareStatement(sql)) {
                for (int index = 0; index < args.length; index++) {
                    int position = index + 1;
                    Object arg = args[index];
                    if (arg instanceof byte[][] bytes) {
                        statement.setArray(position, connection.createArrayOf("bytea", bytes));
                    } else if (arg instanceof long[] numbers) {
                        statement.setArray(
                                position,
                                connection
                                        .unwrap(PGConnection.class)
                                        .createArrayOf("bigint", numbers));
                    } else {
                        statement.setObject(position, arg);
                    }
                }
                check();
                // The deadline is enforced by the network timeout and by cancelActive, which the
                // Operation constructor schedules at remaining(); setQueryTimeout rounds up to
                // whole
                // seconds, so it could only fire after both.
                connection.setNetworkTimeout(Runnable::run, millis());
                synchronized (this) {
                    check();
                    active = statement;
                }
                try {
                    return work.run(statement);
                } finally {
                    synchronized (this) {
                        active = null;
                    }
                }
            }
        }

        private synchronized void cancelActive() {
            if (connecting != null) connecting.abort();
            if (active == null) return;
            try {
                active.cancel();
            } catch (SQLException failure) {
                // The worker classifies the operation outcome when JDBC returns.
            }
        }
    }

    @FunctionalInterface
    private interface Command<T> {
        T run(PreparedStatement command) throws IOException, SQLException;
    }
}
