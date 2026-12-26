using System.Globalization;
using Zlink.Framework.LocationProvider;

internal sealed record TestHostOptions(
    string Mode,
    string? ReadyFilePath,
    string? StopFilePath,
    string? EventFilePath,
    string? RegistryPubEndpoint,
    string? RegistryRouterEndpoint,
    uint? RegistryId,
    string? ChannelName,
    string? ServerEndpoint,
    string? PublisherEndpoint,
    string? PeerRid,
    bool EnablePubSub,
    string? PublishTopic,
    string? PublishValue,
    string? StreamEndpoint,
    string? MeshName,
    string? NodeRid,
    string? BindEndpoint,
    string? PeerEndpoint,
    string? RedisEndpoint,
    string? RedisKeyPrefix,
    string? ActorId,
    string? SpotId,
    int? PayloadBytes,
    int? PlacementWeight,
    string? MetadataValue = null,
    string? OutageControlPrefix = null,
    string? OutageRunId = null,
    string? OutageOrder = null,
    string? StartFilePath = null,
    string? ActorDestroyScenario = null,
    string? ActorDestroyRunId = null,
    string? ActorDestroyControlPrefix = null,
    string? AdvertiseHost = null,
    string? PeerStreamEndpoint = null,
    EntrySpotJoinOptions? EntrySpotJoin = null,
    string? EtcdEndpoints = null,
    string? EtcdNamespace = null
)
{
    internal IZLinkLocationStore CreateLocationStore(
        string? defaultRedisKeyPrefix = null,
        string? missingError = null
    )
    {
        if (EtcdEndpoints is not null)
        {
            var endpoints = EtcdEndpoints.Split(
                ',',
                StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries
            );
            if (endpoints.Length == 0)
                throw new InvalidOperationException(
                    "--etcd-endpoints must contain at least one endpoint."
                );
            if (string.IsNullOrWhiteSpace(EtcdNamespace))
                throw new InvalidOperationException(
                    "--etcd-namespace is required when --etcd-endpoints is set."
                );
            return new ZLinkEtcdLocationStore(etcd =>
            {
                foreach (var endpoint in endpoints)
                    etcd.Endpoints.Add(endpoint);
                etcd.Namespace = EtcdNamespace;
            });
        }

        if (string.IsNullOrWhiteSpace(RedisEndpoint))
            throw new InvalidOperationException(
                missingError ?? "Requires --etcd-endpoints or --redis-endpoint."
            );
        var prefix = !string.IsNullOrWhiteSpace(RedisKeyPrefix)
            ? RedisKeyPrefix
            : defaultRedisKeyPrefix
                ?? throw new InvalidOperationException("Requires --redis-key-prefix.");
        return new ZLinkRedisLocationStore(redis =>
        {
            redis.ConnectionString = RedisEndpoint;
            redis.KeyPrefix = $"{prefix}:location";
        });
    }

    public static TestHostOptions Parse(string[] args)
    {
        var parsed = new ParsedTestHostOptions();

        for (var index = 0; index < args.Length; index++)
        {
            var argument = args[index];
            if (!argument.StartsWith("--", StringComparison.Ordinal))
            {
                parsed.Mode ??= argument;
                continue;
            }

            string ReadValue()
            {
                if (index + 1 >= args.Length)
                    throw new InvalidOperationException($"Missing value for '{argument}'.");

                index++;
                return args[index];
            }

            parsed.Apply(argument, ReadValue);
        }

        parsed.ReadyFilePath ??= Environment.GetEnvironmentVariable("ZLINK_TEST_READY_FILE");
        return parsed.ToOptions();
    }

    private sealed class ParsedTestHostOptions
    {
        public string? ActorDestroyScenario { get; set; }
        public string? ActorDestroyRunId { get; set; }
        public string? ActorDestroyControlPrefix { get; set; }
        public string? AdvertiseHost { get; set; }
        public string? OutageControlPrefix { get; set; }
        public string? OutageRunId { get; set; }
        public string? OutageOrder { get; set; }
        public string? StartFilePath { get; set; }
        public string? RestartFilePath { get; set; }
        public string? EntryJoinValue { get; set; }
        public string? Mode { get; set; }
        public string? ReadyFilePath { get; set; }
        public string? StopFilePath { get; set; }
        public string? EventFilePath { get; set; }
        public string? RegistryPubEndpoint { get; set; }
        public string? RegistryRouterEndpoint { get; set; }
        public uint? RegistryId { get; set; }
        public string? ChannelName { get; set; }
        public string? MetadataValue { get; set; }
        public string? ServerEndpoint { get; set; }
        public string? PublisherEndpoint { get; set; }
        public string? PeerRid { get; set; }
        public bool EnablePubSub { get; set; }
        public string? PublishTopic { get; set; }
        public string? PublishValue { get; set; }
        public string? StreamEndpoint { get; set; }
        public string? PeerStreamEndpoint { get; set; }
        public string? MeshName { get; set; }
        public string? NodeRid { get; set; }
        public string? BindEndpoint { get; set; }
        public string? PeerEndpoint { get; set; }
        public string? EtcdEndpoints { get; set; }
        public string? EtcdNamespace { get; set; }
        public string? RedisEndpoint { get; set; }
        public string? RedisKeyPrefix { get; set; }
        public string? ActorId { get; set; }
        public string? SpotId { get; set; }
        public int? PayloadBytes { get; set; }
        public int? PlacementWeight { get; set; }

        public void Apply(string argument, Func<string> readValue)
        {
            switch (argument)
            {
                case "--advertise-host":
                    AdvertiseHost = readValue();
                    break;
                case "--actor-destroy-scenario":
                    ActorDestroyScenario = readValue();
                    break;
                case "--actor-destroy-run-id":
                    ActorDestroyRunId = readValue();
                    break;
                case "--actor-destroy-control-prefix":
                    ActorDestroyControlPrefix = readValue();
                    break;
                case "--outage-control-prefix":
                    OutageControlPrefix = readValue();
                    break;
                case "--outage-run-id":
                    OutageRunId = readValue();
                    break;
                case "--outage-order":
                    OutageOrder = readValue();
                    break;
                case "--start-file":
                    StartFilePath = readValue();
                    break;
                case "--restart-file":
                    RestartFilePath = readValue();
                    break;
                case "--entry-join":
                    EntryJoinValue = readValue();
                    break;
                case "--ready-file":
                    ReadyFilePath = readValue();
                    break;
                case "--stop-file":
                    StopFilePath = readValue();
                    break;
                case "--event-file":
                    EventFilePath = readValue();
                    break;
                case "--registry-pub-endpoint":
                    RegistryPubEndpoint = readValue();
                    break;
                case "--registry-router-endpoint":
                    RegistryRouterEndpoint = readValue();
                    break;
                case "--registry-id":
                    RegistryId = uint.Parse(readValue(), CultureInfo.InvariantCulture);
                    break;
                case "--channel-name":
                    ChannelName = readValue();
                    break;
                case "--server-endpoint":
                    ServerEndpoint = readValue();
                    break;
                case "--publisher-endpoint":
                    PublisherEndpoint = readValue();
                    break;
                case "--peer-rid":
                    PeerRid = readValue();
                    break;
                case "--enable-pubsub":
                    EnablePubSub = true;
                    break;
                case "--publish-topic":
                    PublishTopic = readValue();
                    break;
                case "--publish-value":
                    PublishValue = readValue();
                    break;
                case "--stream-endpoint":
                    StreamEndpoint = readValue();
                    break;
                case "--peer-stream-endpoint":
                    PeerStreamEndpoint = readValue();
                    break;
                case "--mesh-name":
                    MeshName = readValue();
                    break;
                case "--node-rid":
                    NodeRid = readValue();
                    break;
                case "--bind-endpoint":
                    BindEndpoint = readValue();
                    break;
                case "--peer-endpoint":
                    PeerEndpoint = readValue();
                    break;
                case "--etcd-endpoints":
                    EtcdEndpoints = readValue();
                    break;
                case "--etcd-namespace":
                    EtcdNamespace = readValue();
                    break;
                case "--redis-endpoint":
                    RedisEndpoint = readValue();
                    break;
                case "--redis-key-prefix":
                    RedisKeyPrefix = readValue();
                    break;
                case "--actor-id":
                    ActorId = readValue();
                    break;
                case "--spot-id":
                    SpotId = readValue();
                    break;
                case "--payload-bytes":
                    PayloadBytes = int.Parse(readValue(), CultureInfo.InvariantCulture);
                    break;
                case "--metadata-value":
                    MetadataValue = readValue();
                    break;
                case "--placement-weight":
                    PlacementWeight = int.Parse(readValue(), CultureInfo.InvariantCulture);
                    break;
            }
        }

        public TestHostOptions ToOptions()
        {
            return new TestHostOptions(
                Mode ?? "idle",
                ReadyFilePath,
                StopFilePath,
                EventFilePath,
                RegistryPubEndpoint,
                RegistryRouterEndpoint,
                RegistryId,
                ChannelName,
                ServerEndpoint,
                PublisherEndpoint,
                PeerRid,
                EnablePubSub,
                PublishTopic,
                PublishValue,
                StreamEndpoint,
                MeshName,
                NodeRid,
                BindEndpoint,
                PeerEndpoint,
                RedisEndpoint,
                RedisKeyPrefix,
                ActorId,
                SpotId,
                PayloadBytes,
                PlacementWeight,
                MetadataValue,
                OutageControlPrefix,
                OutageRunId,
                OutageOrder,
                StartFilePath,
                ActorDestroyScenario,
                ActorDestroyRunId,
                ActorDestroyControlPrefix,
                AdvertiseHost,
                PeerStreamEndpoint,
                EntryJoinValue == "1" ? new EntrySpotJoinOptions(RestartFilePath) : null,
                EtcdEndpoints,
                EtcdNamespace
            );
        }
    }
}

internal sealed record EntrySpotJoinOptions(string? RestartFilePath)
{
    public string RequireRestartFile() =>
        RestartFilePath
        ?? throw new InvalidOperationException("--entry-join requires --restart-file.");

    public static string RestartActorId(string actorId) => actorId + "-restart";
}
