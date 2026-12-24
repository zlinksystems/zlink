namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class HostRelocationSealStageTests
{
    public static IEnumerable<object[]> ReproRounds() =>
        Enumerable
            .Range(0, int.Parse(Environment.GetEnvironmentVariable("E1C_ROUNDS") ?? "1"))
            .Select(static round => new object[] { round });

    [Theory]
    [MemberData(nameof(ReproRounds))]
    public Task Repeat_seal(int round)
    {
        _ = round;
        return ST_E1C_seal_without_route_update_closes_session_and_reconnect_binds_same_actor();
    }

    [Theory]
    [MemberData(nameof(ReproRounds))]
    public Task Repeat_relocated(int round)
    {
        _ = round;
        return ST_E1C_delayed_route_update_closes_session_and_reconnect_binds_relocated_actor();
    }

    [Theory]
    [MemberData(nameof(ReproRounds))]
    public Task Repeat_next(int round)
    {
        _ = round;
        return Bound_session_follows_the_actor_through_two_relocations_in_a_row();
    }
}
