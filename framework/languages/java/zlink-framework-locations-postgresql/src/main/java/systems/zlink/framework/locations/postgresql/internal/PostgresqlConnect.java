package systems.zlink.framework.locations.postgresql.internal;

import org.postgresql.Driver;
import org.postgresql.core.SocketFactoryFactory;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;

import javax.net.SocketFactory;

/** Bridges the Store deadline to pgJDBC's blocking connection establishment. */
public final class PostgresqlConnect {
    private static final ThreadLocal<PostgresqlConnect> OPENING = new ThreadLocal<>();

    private final SocketFactory delegate;
    private Socket opening;
    private boolean expired;
    private boolean finished;

    public PostgresqlConnect(Properties properties) throws SQLException {
        delegate = SocketFactoryFactory.getSocketFactory(properties);
    }

    public Connection open(String url, Properties properties) throws SQLException {
        properties.setProperty("socketFactory", Factory.class.getName());
        OPENING.set(this);
        try {
            return new Driver().connect(url, properties);
        } finally {
            OPENING.remove();
            synchronized (this) {
                finished = true;
                opening = null;
            }
        }
    }

    public synchronized void abort() {
        if (finished) return;
        expired = true;
        if (opening != null) close(opening);
    }

    private synchronized Socket track(Socket socket) throws IOException {
        if (finished) return socket;
        if (expired) {
            close(socket);
            throw new SocketTimeoutException("PostgreSQL connection deadline expired");
        }
        opening = socket;
        return socket;
    }

    private static void close(Socket socket) {
        try {
            socket.close();
        } catch (IOException closedSocket) {
            // The driver reports the connection outcome on the Store worker.
        }
    }

    /** pgJDBC constructs its socket factory reflectively on the Store worker. */
    public static final class Factory extends SocketFactory {
        private final PostgresqlConnect connection = OPENING.get();

        @Override
        public Socket createSocket() throws IOException {
            return connection.track(connection.delegate.createSocket());
        }

        @Override
        public Socket createSocket(String host, int port) throws IOException {
            return connection.track(connection.delegate.createSocket(host, port));
        }

        @Override
        public Socket createSocket(InetAddress host, int port) throws IOException {
            return connection.track(connection.delegate.createSocket(host, port));
        }

        @Override
        public Socket createSocket(String host, int port, InetAddress local, int localPort)
                throws IOException {
            return connection.track(connection.delegate.createSocket(host, port, local, localPort));
        }

        @Override
        public Socket createSocket(InetAddress host, int port, InetAddress local, int localPort)
                throws IOException {
            return connection.track(connection.delegate.createSocket(host, port, local, localPort));
        }
    }
}
