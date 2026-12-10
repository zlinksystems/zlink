package systems.zlink.framework.locations.postgresql;

import java.time.Duration;

public final class ZLinkPostgresqlLocationOptions {
    private String connectionString;
    private String schema = "zlink";
    private String namespace;
    private Duration operationTimeout = Duration.ofSeconds(5);

    public String connectionString() {
        return connectionString;
    }

    public ZLinkPostgresqlLocationOptions setConnectionString(String value) {
        connectionString = value;
        return this;
    }

    public String schema() {
        return schema;
    }

    public ZLinkPostgresqlLocationOptions setSchema(String value) {
        schema = value;
        return this;
    }

    public String namespace() {
        return namespace;
    }

    public ZLinkPostgresqlLocationOptions setNamespace(String value) {
        namespace = value;
        return this;
    }

    public Duration operationTimeout() {
        return operationTimeout;
    }

    public ZLinkPostgresqlLocationOptions setOperationTimeout(Duration value) {
        operationTimeout = value;
        return this;
    }
}
