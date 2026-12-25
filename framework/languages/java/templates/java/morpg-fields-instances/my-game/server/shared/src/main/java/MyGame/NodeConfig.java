package MyGame;

public record NodeConfig(
        String id,
        String locationEndpoint,
        String locationNamespace,
        String meshEndpoint,
        String streamEndpoint,
        java.util.List<String> fieldIds,
        int fieldCapacity,
        int dungeonCapacity) {}
