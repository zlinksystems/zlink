package MyGame;

import java.util.List;

public record NodeConfig(
        String id,
        String locationEndpoint,
        String locationNamespace,
        String meshEndpoint,
        String streamEndpoint,
        int townCapacity,
        int dungeonCapacity,
        List<String> townIds) {}
