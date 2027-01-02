using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;

namespace MyGame.Shared;

public sealed class StartupSummary(string layout)
{
    private readonly List<string> roles = [];
    private readonly List<(ZLinkListenerKind Kind, string Name)> listeners = [];

    public string Layout { get; } = layout;
    public string StoreKind { get; private set; } = "unknown";
    public IReadOnlyList<string> Roles => roles;
    public IReadOnlyList<(ZLinkListenerKind Kind, string Name)> Listeners => listeners;

    public void UseStore(IZLinkFrameworkOptions options, IZLinkLocationStore store)
    {
        StoreKind = store is ZLinkInMemoryLocationStore ? "in-memory" : "etcd";
        options.AddLocationStore(store);
    }

    public void AddRole(
        string role,
        ZLinkListenerKind? listenerKind = null,
        string? listenerName = null
    )
    {
        roles.Add(role);
        if (listenerKind is { } kind && listenerName is not null)
            listeners.Add((kind, listenerName));
    }
}
