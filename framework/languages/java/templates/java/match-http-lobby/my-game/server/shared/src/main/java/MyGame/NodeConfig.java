package MyGame;

public record NodeConfig(
        String id,
        String locationEndpoint,
        String locationNamespace,
        String meshEndpoint,
        String streamEndpoint,
        String httpEndpoint,
        String sessionEndpoint,
        int roomCapacity) {}
