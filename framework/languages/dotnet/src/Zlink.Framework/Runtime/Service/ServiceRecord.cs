namespace Zlink.Framework.Runtime.Protocol.ServiceWireV1;

internal sealed partial class ServiceRecord
{
    internal void Clear()
    {
        // ServiceRecord has only the command oneof (service-wire-v1.proto:22-31). Clear any fields added alongside it.
        ClearCommand();
        _unknownFields = null;
    }
}
