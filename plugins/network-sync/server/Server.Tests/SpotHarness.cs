using System.Reflection;
using Microsoft.Extensions.Logging.Abstractions;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;

namespace Zlink.NetworkSync.Server.Tests;

/// <summary>Answers any interface member with a default so a Spot can be driven without a Framework runtime.</summary>
public class FakeProxy : DispatchProxy
{
    public Dictionary<string, object?> Values { get; } = [];
    public List<object?> Sent { get; } = [];
    public List<Type> SentTypes { get; } = [];
    public List<string> Calls { get; } = [];
    public object? Serializer { get; private set; }
    public Dictionary<string, Type> ActorPacketHandlers { get; } = [];

    protected override object? Invoke(MethodInfo? method, object?[]? args)
    {
        var name = method!.Name;
        Calls.Add(name);
        if (name == "AddActorPacket" && args is [string packet])
            ActorPacketHandlers.Add(packet, method.GetGenericArguments()[0]);
        if (name == "AddSerializer" && args is [_, var serializer, _])
            Serializer = serializer;
        if (name == "Send" && args is { Length: 1 })
        {
            Sent.Add(args[0]);
            SentTypes.Add(method.GetGenericArguments()[0]);
        }
        if (Values.TryGetValue(name, out var value))
            return value;
        var type = method.ReturnType;
        if (type == typeof(void))
            return null;
        if (type == typeof(string))
            return "fake";
        if (type == typeof(Task))
            return Task.CompletedTask;
        if (type == typeof(ValueTask))
            return default(ValueTask);
        if (type == typeof(ValueTask<bool>))
            return ValueTask.FromResult(true);
        if (type.IsInterface)
        {
            var child = typeof(DispatchProxy).GetMethods().First(m => m.Name == "Create" && m.IsGenericMethodDefinition).MakeGenericMethod(type, typeof(FakeProxy)).Invoke(null, null)!;
            Values[name] = child;
            return child;
        }
        return type.IsValueType ? Activator.CreateInstance(type) : null;
    }

    public static T Make<T>(params (string Member, object? Value)[] values) where T : class
    {
        var proxy = DispatchProxy.Create<T, FakeProxy>();
        foreach (var (member, value) in values)
            ((FakeProxy)(object)proxy).Values[member] = value;
        return proxy;
    }

    public static IReadOnlyList<Type> SentTypesOf(object proxy) => ((FakeProxy)proxy).SentTypes;

    public static IReadOnlyList<string> CallsOf(object proxy) => ((FakeProxy)proxy).Calls;

    public static IReadOnlyList<object?> SentBy(object proxy) => ((FakeProxy)proxy).Sent;
}

public sealed class ManualTime : TimeProvider
{
    private long _timestamp = 1_000_000;
    public override long TimestampFrequency => TimeSpan.TicksPerSecond;
    public override long GetTimestamp() => Interlocked.Read(ref _timestamp);
    public void SetTimestamp(long timestamp) => Interlocked.Exchange(ref _timestamp, timestamp);
    public void Advance(TimeSpan duration) => Interlocked.Add(ref _timestamp, duration.Ticks);
}
