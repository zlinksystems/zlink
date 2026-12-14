using Zlink.Framework.Runtime.Actors;

namespace Zlink.Framework.UnitTests;

/// <summary>
/// The binding lane's admission runs for every local push and every record 36. Both
/// entries share one core with no delegate or closure of their own: the call that finds no
/// binding allocates only what the lane work item itself needs.
/// </summary>
public sealed class SessionBindingAdmissionAllocationTests
{
    // The shared lane work item, state and awaited result measured 952 bytes
    // on x64. Allow one pointer of layout headroom; the old wrapper allocated
    // 24 additional bytes per local admission.
    private const long SharedAdmissionBaselineBytes = 952;
    private static long MaxBytesPerCall => SharedAdmissionBaselineBytes + IntPtr.Size;

    [Fact]
    public void Local_admission_allocates_no_delegate_of_its_own()
    {
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            TimeSpan.FromSeconds(1),
            TimeProvider.System
        );
        var tenure = new ZLinkSessionOutboundTenure("absent-actor", 1, 1, 1, RoutingId.From("s"));
        var frame = new byte[] { 1 };
        const int calls = 256;

        var bytes = PerCallAllocation.MinWindow(
            () =>
                Assert.Equal(
                    ZLinkSessionOutboundAdmissionKind.NoBinding,
                    table.AdmitOutboundAsync(tenure, frame).AsTask().GetAwaiter().GetResult().Kind
                ),
            calls,
            warmup: 64
        );

        Assert.True(bytes / calls <= MaxBytesPerCall, $"{bytes / calls} bytes per call");
    }

    [Fact]
    public void Record_36_admission_allocates_no_delegate_of_its_own()
    {
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            TimeSpan.FromSeconds(1),
            TimeProvider.System
        );
        var push = new ZLinkSessionPushIdentity("absent-actor", 1, 1);
        var frame = new byte[] { 1 };
        const int calls = 256;

        var bytes = PerCallAllocation.MinWindow(
            () =>
                Assert.Equal(
                    ZLinkSessionOutboundAdmissionKind.NoBinding,
                    table
                        .AdmitBoundSessionPushAsync(push, frame, null)
                        .AsTask()
                        .GetAwaiter()
                        .GetResult()
                        .Kind
                ),
            calls,
            warmup: 64
        );

        Assert.True(bytes / calls <= MaxBytesPerCall, $"{bytes / calls} bytes per call");
    }
}
