package systems.zlink.samples.tictactoe.server.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.net.URI;
import java.util.List;

@ConfigurationProperties("sample")
public record ApiSettings(
        String nodeId,
        String apiBindUrl,
        String apiChannelEndpoint,
        List<String> playEndpoints,
        String routeEndpoint,
        List<String> spotEndpoints,
        String locationEndpoint,
        String locationNamespace,
        String logDirectory)
        implements SampleLogSettings {

    public ApiSettings {
        require(nodeId, "nodeId");
        require(apiBindUrl, "apiBindUrl");
        require(apiChannelEndpoint, "apiChannelEndpoint");
        if (playEndpoints == null || playEndpoints.isEmpty()) {
            throw new IllegalArgumentException("sample.playEndpoints is required");
        }
        require(routeEndpoint, "routeEndpoint");
        if (spotEndpoints == null || spotEndpoints.isEmpty()) {
            throw new IllegalArgumentException("sample.spotEndpoints is required");
        }
        require(locationEndpoint, "locationEndpoint");
        require(locationNamespace, "locationNamespace");
        require(logDirectory, "logDirectory");
    }

    public int apiHttpPort() {
        return URI.create(apiBindUrl).getPort();
    }

    private static void require(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("sample." + name + " is required");
        }
    }
}
