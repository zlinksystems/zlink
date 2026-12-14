using System;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using Xunit;

namespace Systems.Zlink.Tests;

public sealed class test_message
{
    [Theory]
    [InlineData(0)]
    [InlineData(29)]
    [InlineData(30)]
    public void allocated_owned_message_is_not_reused_by_another_owner(int size)
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());

        Message original = Message.Allocate(size);
        original.Dispose();
        using Message replacement = Message.Allocate(size);

        Assert.NotSame(original, replacement);
        Assert.True(original.AsSpan().IsEmpty);
        Assert.Equal(size, replacement.Size);
    }

    [Fact]
    public void repeated_owned_disposal_does_not_release_a_pooled_native_block()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());

        Message original = Message.Allocate(3);
        original.Dispose();
        original.Dispose();

        using Message replacement = Message.Allocate(3);
        "new"u8.CopyTo(replacement.AsSpan());
        Assert.Equal("new"u8.ToArray(), replacement.ToArray());
    }

    [Fact]
    public async Task disposed_owner_cannot_touch_reused_native_header()
    {
        using Message original = Message.From("old"u8);
        nint address = NativeHeaderAddress(original);
        original.Dispose();

        using Message replacement = await Task.Factory.StartNew(
            () => Message.From("new"u8), CancellationToken.None,
            TaskCreationOptions.LongRunning, TaskScheduler.Default);
        Assert.Equal(address, NativeHeaderAddress(replacement));
        Assert.NotSame(original, replacement);
        Assert.Empty(original.ToArray());
        Assert.True(original.AsSpan().IsEmpty);
        original.AsSpan().Fill(0xff);
        original.Dispose();
        await original.DisposeAsync();

        using Message simultaneous = Message.From("other"u8);
        Assert.Equal("new"u8.ToArray(), replacement.ToArray());
        Assert.NotEqual(address, NativeHeaderAddress(simultaneous));
    }

    [Fact]
    public void native_header_pool_retains_only_its_capacity()
    {
        const int overflow = 16;
        var messages = new Message[Message.NativeStoragePoolCapacity + overflow];

        AllocateAndDisposeBatch();
        long before = Message.NativeStorageAllocationCount;
        AllocateAndDisposeBatch();
        Assert.Equal(overflow, Message.NativeStorageAllocationCount - before);

        void AllocateAndDisposeBatch()
        {
            try
            {
                for (var i = 0; i < messages.Length; i++)
                    messages[i] = Message.Allocate(3);
            }
            finally
            {
                foreach (Message? message in messages)
                    message?.Dispose();
            }
        }
    }

    private static unsafe nint NativeHeaderAddress(Message message) =>
        (nint)Unsafe.AsPointer(ref message.Handle);

    [Fact]
    public void message_move_is_public_contract()
    {
        Assert.NotNull(typeof(Message).GetMethod("Move",
            BindingFlags.Public | BindingFlags.Instance,
            binder: null, types: new[] { typeof(Message) },
            modifiers: null));
    }

    [Fact]
    public void native_message_copy_increments_ref_count_for_shared_storage()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        byte[] payload = new byte[512];
        new Random(1234).NextBytes(payload);
        var source = new Message((ReadOnlySpan<byte>)payload);
        using Message copy = source.Copy();

        Assert.True(source.RefCount >= 2);
        Assert.True(copy.RefCount >= 2);
        Assert.True(copy.AsReadOnlySpan().SequenceEqual(source.AsReadOnlySpan()));

        source.Dispose();
        Assert.True(copy.AsReadOnlySpan().SequenceEqual(payload));
        Assert.Equal(1, copy.RefCount);
    }

    [Fact]
    public void message_move_transfers_payload_and_leaves_source_empty()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        byte[] payload = new byte[512];
        new Random(4321).NextBytes(payload);
        using var source = Message.From(payload);
        Message shared = source.Copy();
        using var destination = Message.From("replaced"u8);

        source.Move(destination);

        Assert.True(source.IsEmpty);
        Assert.Equal(1, source.RefCount);
        Assert.True(destination.AsReadOnlySpan().SequenceEqual(payload));
        Assert.True(destination.RefCount >= 2);

        shared.Dispose();
        Assert.True(destination.AsReadOnlySpan().SequenceEqual(payload));
        Assert.Equal(1, destination.RefCount);
    }

    [Fact]
    public void message_clone_creates_independent_payload()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using Message source = Message.Allocate(512);
        source.AsSpan().Fill(0x2A);
        using Message clone = source.Clone();

        source.AsSpan()[0] = 0x5C;
        Assert.Equal(0x2A, clone.AsReadOnlySpan()[0]);
        Assert.Equal(1, source.RefCount);
        Assert.Equal(1, clone.RefCount);
    }

    [Fact]
    public void message_from_copy_preserves_snapshot_storage()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        byte[] payload = new byte[512];
        new Random(1234).NextBytes(payload);
        using var source = Message.From(payload);
        payload[0] ^= 0xFF;

        using Message copy = source.Copy();

        Assert.True(source.RefCount >= 2);
        Assert.True(copy.RefCount >= 2);
        Assert.True(copy.AsReadOnlySpan().SequenceEqual(source.AsReadOnlySpan()));
        Assert.NotEqual(payload[0], source.AsReadOnlySpan()[0]);
    }

    [Fact]
    public void message_from_message_copies_payload()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var source = Message.From("copy-source"u8);
        using Message copy = Message.From(source);

        Assert.True(copy.AsReadOnlySpan().SequenceEqual("copy-source"u8));
    }

    [Fact]
    public void message_string_helpers_round_trip_utf8_payload()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        const string payload = "dotnet-메시지";
        using Message message = Message.From(payload, Encoding.UTF8);

        Assert.Equal(payload, message.GetString());
        Assert.True(message.AsReadOnlySpan().SequenceEqual(Encoding.UTF8.GetBytes(payload)));
    }

    [Fact]
    public void message_allocate_exposes_writable_owned_payload()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using Message message = Message.Allocate(3);
        Assert.False(message.IsEmpty);
        Span<byte> span = message.AsSpan();
        span[0] = 0x01;
        span[1] = 0x02;
        span[2] = 0x03;

        Assert.Equal(new byte[] { 0x01, 0x02, 0x03 }, message.ToArray());
    }

    [Fact]
    public void message_span_access_is_bounded_by_message_lifetime()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        Message message = Message.Allocate(4);
        Span<byte> span = message.AsSpan();
        "view"u8.CopyTo(span);
        byte[] snapshot = message.ToArray();

        message.Dispose();

        Assert.Equal("view"u8.ToArray(), snapshot);
        Assert.True(message.AsSpan().IsEmpty);
        Assert.True(message.AsReadOnlySpan().IsEmpty);
    }

}
