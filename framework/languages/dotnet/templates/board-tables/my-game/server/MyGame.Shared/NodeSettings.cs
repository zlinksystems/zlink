using System.Text.Json;

namespace MyGame.Shared;

public sealed record NodeSettings(
    string Id,
    string EtcdEndpoint,
    string LocationNamespace,
    string RedisEndpoint,
    string KeyPrefix,
    string? MeshEndpoint,
    string? StreamEndpoint = null,
    int TableCapacity = 0,
    string? ApiEndpoint = null,
    string? PlayerRecordsKeyPrefix = null
)
{
    public static NodeSettings Load(string[] args)
    {
        var config = args.FirstOrDefault(arg =>
            arg.StartsWith("--config=", StringComparison.Ordinal)
        )?["--config=".Length..];
        var index = Array.IndexOf(args, "--config");
        if (config is null && index >= 0 && index + 1 < args.Length)
            config = args[index + 1];
        if (string.IsNullOrWhiteSpace(config))
            throw new ArgumentException("Pass --config <path>.");
        var settings =
            JsonSerializer.Deserialize<NodeSettings>(
                File.ReadAllText(config),
                new JsonSerializerOptions { PropertyNameCaseInsensitive = true }
            ) ?? throw new InvalidDataException("Node configuration is empty.");
        ArgumentException.ThrowIfNullOrWhiteSpace(settings.Id);
        ArgumentException.ThrowIfNullOrWhiteSpace(settings.EtcdEndpoint);
        ArgumentException.ThrowIfNullOrWhiteSpace(settings.LocationNamespace);
        ArgumentException.ThrowIfNullOrWhiteSpace(settings.RedisEndpoint);
        if (settings.MeshEndpoint is null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(settings.ApiEndpoint);
            ArgumentException.ThrowIfNullOrWhiteSpace(settings.KeyPrefix);
        }
        else
            ArgumentException.ThrowIfNullOrWhiteSpace(settings.MeshEndpoint);
        ArgumentOutOfRangeException.ThrowIfNegative(settings.TableCapacity);
        return settings;
    }
}
