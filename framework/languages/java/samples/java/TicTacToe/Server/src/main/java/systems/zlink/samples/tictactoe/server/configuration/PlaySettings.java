package systems.zlink.samples.tictactoe.server.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties("sample")
public record PlaySettings(
        String nodeId,
        List<String> apiChannelEndpoints,
        String playEndpoint,
        List<String> playEndpoints,
        String spotEndpoint,
        String spotPubSubEndpoint,
        String locationEndpoint,
        String locationNamespace,
        String peerSpotEndpoint,
        String peerSpotPubSubEndpoint,
        String logDirectory)
        implements SampleLogSettings {

    public PlaySettings {
        require(nodeId, "nodeId");
        if (apiChannelEndpoints == null
                || apiChannelEndpoints.size() != 2
                || apiChannelEndpoints.stream()
                        .anyMatch(endpoint -> endpoint == null || endpoint.isBlank())) {
            throw new IllegalArgumentException(
                    "sample.apiChannelEndpoints must contain Api A and Api B endpoints");
        }
        require(playEndpoint, "playEndpoint");
        if (playEndpoints == null || playEndpoints.isEmpty()) {
            throw new IllegalArgumentException("sample.playEndpoints is required");
        }
        require(spotEndpoint, "spotEndpoint");
        require(spotPubSubEndpoint, "spotPubSubEndpoint");
        require(locationEndpoint, "locationEndpoint");
        require(locationNamespace, "locationNamespace");
        require(peerSpotEndpoint, "peerSpotEndpoint");
        require(peerSpotPubSubEndpoint, "peerSpotPubSubEndpoint");
        require(logDirectory, "logDirectory");
    }

    public int playIndex() {
        int index = playEndpoints.indexOf(playEndpoint);
        return index >= 0 ? index : 0;
    }

    public String routeEndpoint() {
        return spotEndpoint;
    }

    private static void require(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("sample." + name + " is required");
        }
    }
}
