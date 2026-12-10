using System.Numerics;

namespace Zlink.NetworkSync.Server;

public readonly ref struct NetworkSyncCells
{
    public void Near(Vector3 center, float radius, List<NetworkSyncObjectId> destination) =>
        throw new NotSupportedException();
}
