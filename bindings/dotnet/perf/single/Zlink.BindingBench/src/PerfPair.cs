using Systems.Zlink;

internal static class PerfPair
{
    internal static int RunPair(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var receiver = context.CreatePairSocket();
        using var sender = context.CreatePairSocket();
        SingleSockets.Connect(options, receiver, sender);

        using var received = Received.Create();
        return new SingleBatch(options).RunOneWay(sender, receiver,
            payload => PerfSocketIo.SendMeasurement(sender, payload),
            flags => receiver.Recv(received, flags)
                ? SingleBatch.CheckEnvelope(received) : null);
    }
}
