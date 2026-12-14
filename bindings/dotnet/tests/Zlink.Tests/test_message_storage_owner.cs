using System.Reflection;
using System.Runtime.CompilerServices;
using Xunit;
using Xunit.Abstractions;

namespace Systems.Zlink.Tests;

public sealed class test_message_storage_owner(ITestOutputHelper output)
{
    [Fact]
    public void two_part_sends_reuse_storage_owners_after_warmup()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var sender = context.CreateDealerSocket();
        using var receiver = context.CreateRouterSocket();
        var endpoint = CoreTestSupport.NewEndpoint("inproc", "message-storage-owner");
        receiver.Bind(endpoint);
        sender.Connect(endpoint);

        var payload = new byte[64];
        void Exchange(byte sequence)
        {
            payload[0] = sequence;
            using (var body = Message.Allocate(payload.Length))
            using (var tail = Message.Allocate(0))
            {
                payload.CopyTo(body.AsSpan());
                sender.Send().Message(body).Message(tail).Submit();
            }

            using var received = Received.Create();
            Assert.True(receiver.Recv(received));
            Assert.Equal(2, received.Parts.Count);
            Assert.Equal(payload, received.Parts[0].ToArray());
            Assert.Empty(received.Parts[1].ToArray());
        }

        Exchange(0);
        const int sendCount = 32;
        long before = Message.StorageOwnerCreationCount;
        for (byte sequence = 1; sequence <= sendCount; sequence++)
            Exchange(sequence);
        long created = Message.StorageOwnerCreationCount - before;
        output.WriteLine($"New finalizable storage allocations for {sendCount} two-part sends: {created}");
        Assert.True(created == 0,
            $"Expected zero new finalizable storage allocations after warmup, measured {created}.");
    }

    [Fact]
    public void abandoned_reused_owner_closes_live_frame_and_frees_header()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        Assert.Null(typeof(Message).GetMethod("Finalize",
            BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.DeclaredOnly));
        var (owner, shared) = AbandonReusedOwner();
        using (shared)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();

            Assert.True(owner.TryGetTarget(out var finalized));
            Assert.False(finalized.HasHeader);
            Assert.Equal(1, shared.RefCount);
        }
    }

    [Fact]
    public void disposed_message_cannot_touch_its_reused_owner()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var old = Message.From("old"u8);
        var storage = Assert.IsType<Message.StorageOwner>(old.NativeStorage);
        old.Dispose();

        using var current = Message.From("new"u8);
        Assert.NotSame(old, current);
        Assert.Same(storage, current.NativeStorage);

        old.Dispose();
        Assert.True(old.DisposeAsync().IsCompletedSuccessfully);
        Assert.True(old.AsSpan().IsEmpty);
        Assert.Empty(old.ToArray());
        Assert.Equal(0, old.Size);
        Assert.Null(old.NativeStorage);

        using var other = Message.From("other"u8);
        Assert.NotSame(storage, other.NativeStorage);
        Assert.Equal("new", current.GetString());
    }

    [Fact]
    public void dispose_on_a_foreign_thread_closes_frame_and_frees_header()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var message = Message.Allocate(64);
        using var shared = message.Copy();
        var storage = Assert.IsType<Message.StorageOwner>(message.NativeStorage);
        Assert.Equal(2, shared.RefCount);

        var disposer = new Thread(message.Dispose);
        disposer.Start();
        disposer.Join();

        Assert.Null(message.NativeStorage);
        Assert.False(storage.HasHeader);
        Assert.Equal(1, shared.RefCount);
    }

    [Fact]
    public void dispose_above_pool_capacity_closes_frame_and_frees_header()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        var messages = new Message[Message.StoragePoolCapacity + 1];
        try
        {
            for (int i = 0; i < messages.Length; i++)
                messages[i] = Message.Allocate(64);

            var overflow = messages[^1];
            var storage = Assert.IsType<Message.StorageOwner>(overflow.NativeStorage);
            var first = Assert.IsType<Message.StorageOwner>(messages[0].NativeStorage);
            using var shared = overflow.Copy();
            Assert.Equal(2, shared.RefCount);

            for (int i = 0; i < messages.Length - 1; i++)
                messages[i].Dispose();
            overflow.Dispose();

            Assert.True(first.HasHeader);
            Assert.False(storage.HasHeader);
            Assert.Equal(1, shared.RefCount);
        }
        finally
        {
            foreach (var message in messages)
                message?.Dispose();
        }
    }

    [Fact]
    public void thread_exit_allows_pooled_owner_to_finalize()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        WeakReference<Message.StorageOwner>? pooled = null;
        var cachedBeforeThreadExit = false;
        var thread = new Thread(() =>
        {
            var message = Message.Allocate(64);
            var owner = message.NativeStorage!;
            message.Dispose();
            cachedBeforeThreadExit = owner.HasHeader;
            pooled = new WeakReference<Message.StorageOwner>(owner, trackResurrection: true);
        });
        thread.Start();
        thread.Join();

        GC.Collect();
        GC.WaitForPendingFinalizers();

        Assert.True(cachedBeforeThreadExit);
        Assert.NotNull(pooled);
        Assert.True(pooled.TryGetTarget(out var finalized));
        Assert.False(finalized.HasHeader);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (WeakReference<Message.StorageOwner>, Message) AbandonReusedOwner()
    {
        var warmup = Message.Allocate(64);
        var owner = Assert.IsType<Message.StorageOwner>(warmup.NativeStorage);
        warmup.Dispose();

        var leaked = Message.Allocate(64);
        Assert.Same(owner, leaked.NativeStorage);
        var shared = leaked.Copy();
        Assert.Equal(2, shared.RefCount);
        return (new WeakReference<Message.StorageOwner>(owner, trackResurrection: true), shared);
    }
}
