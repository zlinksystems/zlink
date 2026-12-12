namespace Zlink.Framework.Runtime.Protocol.ServiceWireV1;

internal sealed partial class ServiceRecord
{
    internal void Clear()
    {
        ClearCommand();
        _unknownFields = null;
    }
}
