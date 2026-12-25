package MyGame;

public record NodeConfig(
        String id,
        String locationEndpoint,
        String locationNamespace,
        String meshEndpoint,
        String streamEndpoint,
        int roomCapacity,
        boolean bootstrap) {}
