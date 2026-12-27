using System.Diagnostics;
using System.Text.Json;
using Xunit;

namespace Zlink.Framework.SampleRegressionTests;

public sealed partial class RegressionTests
{
    [Fact]
    public void ZoneWorldAnnouncementRunnerRequiresAndMatchesThePublishedId()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        var client = ReadSource(Path.Combine(sampleRoot, "Client", "Scenarios.cs"));
        var shell = ReadSource(Path.Combine(sampleRoot, "run_sample.sh"));
        var powershell = ReadSource(Path.Combine(sampleRoot, "run_sample.ps1"));

        Assert.Contains(
            "d1 announcementId={published.AnnouncementId}",
            client,
            StringComparison.Ordinal
        );
        Assert.Contains("d1 announcementId=([[:alnum:]_-]+)", shell, StringComparison.Ordinal);
        Assert.Contains("D1 announcement ID missing", shell, StringComparison.Ordinal);
        Assert.Contains("([^[:alnum:]_-]|$)", shell, StringComparison.Ordinal);
        Assert.Contains("d1 announcementId=(\\S+)", powershell, StringComparison.Ordinal);
        Assert.Contains(
            "Get-Content -Raw -LiteralPath $ClientLog",
            powershell,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "IsNullOrWhiteSpace($AnnouncementId)",
            powershell,
            StringComparison.Ordinal
        );
        Assert.Contains("(?<![A-Za-z0-9_-])", powershell, StringComparison.Ordinal);
        Assert.Contains("(?![A-Za-z0-9_-])", powershell, StringComparison.Ordinal);
        Assert.Contains("$announcementId", powershell, StringComparison.Ordinal);

        Assert.Contains(
            "Get-ZoneWorldAnnouncementId $announcementText",
            powershell,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "scenario_selected ZW-D2 && ! scenario_selected ZW-D1",
            shell,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Test-ZoneWorldVerdictSelected \"ZW-D1-subscribers\"",
            powershell,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Test-ZoneWorldVerdictSelected \"ZW-D1-spots\"",
            powershell,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Test-ZoneWorldVerdictSelected \"ZW-D2\"",
            powershell,
            StringComparison.Ordinal
        );

        var temp = Path.Combine(Path.GetTempPath(), "zoneworld-id-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(temp);
        try
        {
            var psScript = Path.Combine(temp, "verify.ps1");
            var psFunctions = ScriptPart(
                powershell,
                "function Get-ZoneWorldAnnouncementId {",
                "function Assert-ZoneWorldPhase {"
            );
            var actualLogReader = ScriptPart(
                powershell,
                "function Get-ZoneWorldLogText {",
                "function Split-ZoneWorldLogLines {"
            );
            var actualMatcher = ScriptPart(
                powershell,
                "function Test-ZoneWorldAnnouncementEveryLog {",
                "function Get-ZoneWorldAnnouncementId {"
            );
            File.WriteAllText(
                psScript,
                actualLogReader + actualMatcher + psFunctions + PowerShellAnnouncementChecks(temp)
            );
            Assert.Equal(0, RunScript("pwsh", $"-NoProfile -File {psScript}", temp));

            var bashScript = Path.Combine(temp, "verify.sh");
            var bashFunction =
                ScriptPart(
                    shell,
                    "runner_scenario_announcement_id() {",
                    "\n}\n\nextract_d1_announcement_id() {"
                )
                + "\n}"
                + ScriptPart(shell, "extract_d1_announcement_id() {", "\n}\n\n# Passes only when")
                + "\n}";
            File.WriteAllText(bashScript, BashAnnouncementChecks(temp, bashFunction));
            Assert.Equal(0, RunScript("bash", bashScript, temp));
        }
        finally
        {
            Directory.Delete(temp, recursive: true);
        }
    }

    private static string ScriptPart(string source, string start, string end)
    {
        var first = source.IndexOf(start, StringComparison.Ordinal);
        var last =
            first < 0 ? -1 : source.IndexOf(end, first + start.Length, StringComparison.Ordinal);
        Assert.True(first >= 0 && last > first, $"Script section not found: {start}");
        return source[first..last];
    }

    private static int RunScript(string file, string args, string workingDirectory)
    {
        using var process = Process.Start(
            new ProcessStartInfo(file, args)
            {
                WorkingDirectory = workingDirectory,
                UseShellExecute = false,
            }
        )!;
        process.WaitForExit();
        return process.ExitCode;
    }

    private static string PowerShellAnnouncementChecks(string dir) =>
        "$LogDir='"
        + dir.Replace("'", "''", StringComparison.Ordinal)
        + "'\n"
        + "foreach ($t in @(\"d1 announcementId=ann-0001`n\",\"d1 announcementId=ann-0001`r`n\")) { if ((Get-ZoneWorldAnnouncementId $t) -ne 'ann-0001') { exit 1 } }\n"
        + "foreach ($t in @('', \"d1 announcementId=`n\",\"F4 announcement=ann-0001`n\")) { if (Get-ZoneWorldAnnouncementId $t) { exit 2 } }; if ((Get-ZoneWorldAnnouncementId \"d1 announcementId=ann-0002`n\") -ne 'ann-0002') { exit 5 }; if ((Get-ZoneWorldAnnouncementId \"d1 announcementId=ann-00010`n\") -ne 'ann-00010') { exit 6 }\n"
        + "function Write-NodeLog([string]$node, [string]$line) { Set-Content -LiteralPath (Join-Path $LogDir ($node+'.out.log')) -Value $line -NoNewline }; Write-NodeLog 'zone-node-1' 'fanout subscriber received announcement. node=zone-node-1, announcement=ann-0001, zones=3'; Write-NodeLog 'zone-node-2' 'fanout subscriber received announcement. node=zone-node-2, announcement=ann-0001, zones=3'; if (-not (Test-ZoneWorldAnnouncementEveryLog @('zone-node-1','zone-node-2') 'fanout subscriber received announcement' 'ann-0001')) { exit 3 }; foreach ($wrongId in @('ann-0002','ann-00010')) { Write-NodeLog 'zone-node-2' ('fanout subscriber received announcement. node=zone-node-2, announcement=' + $wrongId + ', zones=3'); if (Test-ZoneWorldAnnouncementEveryLog @('zone-node-1','zone-node-2') 'fanout subscriber received announcement' 'ann-0001') { exit 4 } }; Write-NodeLog 'zone-node-2' 'F4 announcement=ann-0001'; if (Test-ZoneWorldAnnouncementEveryLog @('zone-node-1','zone-node-2') 'fanout subscriber received announcement' 'ann-0001') { exit 7 }; Write-NodeLog 'zone-node-3' 'fanout subscriber received announcement. node=zone-node-3, announcement=ann-0001, zones=3'; if (-not (Test-ZoneWorldAnnouncementEveryLog @('zone-node-3') 'fanout subscriber received announcement' 'ann-0001')) { exit 8 }; foreach ($wrongId in @('ann-0002','ann-00010')) { Write-NodeLog 'zone-node-3' ('fanout subscriber received announcement. node=zone-node-3, announcement=' + $wrongId + ', zones=3'); if (Test-ZoneWorldAnnouncementEveryLog @('zone-node-3') 'fanout subscriber received announcement' 'ann-0001') { exit 9 } }; Write-NodeLog 'zone-node-3' 'F4 announcement=ann-0001'; if (Test-ZoneWorldAnnouncementEveryLog @('zone-node-3') 'fanout subscriber received announcement' 'ann-0001') { exit 10 }\n";

    private static string BashAnnouncementChecks(string dir, string function) =>
        "set -euo pipefail\nLOG_DIR='"
        + dir
        + "'\nSCENARIO=all\n"
        + function
        + "\nselects() { return 0; }; pass() { :; }; fail() { status=1; }\nstatus=0\n"
        + "printf '%s\\n' 'd1 announcementId=ann-0001' >\"$LOG_DIR/client.log\"; [[ $(extract_d1_announcement_id \"$LOG_DIR/client.log\") == ann-0001 ]]; printf '%s\\r\\n' 'd1 announcementId=ann-0001' >\"$LOG_DIR/client.log\"; [[ $(extract_d1_announcement_id \"$LOG_DIR/client.log\") == ann-0001 ]]; for bad in 'd1 announcementId=' 'F4 announcement=ann-0001'; do printf '%s\\n' \"$bad\" >\"$LOG_DIR/client.log\"; [[ -z $(extract_d1_announcement_id \"$LOG_DIR/client.log\") ]]; done; printf '%s\\n' 'd1 announcementId=ann-0002' >\"$LOG_DIR/client.log\"; [[ $(extract_d1_announcement_id \"$LOG_DIR/client.log\") == ann-0002 ]]; printf '%s\\n' 'd1 announcementId=ann-00010' >\"$LOG_DIR/client.log\"; [[ $(extract_d1_announcement_id \"$LOG_DIR/client.log\") == ann-00010 ]]; rm \"$LOG_DIR/client.log\"; [[ -z $(extract_d1_announcement_id \"$LOG_DIR/client.log\") ]]\n"
        + "status=0; printf '%s\\n' 'fanout subscriber received announcement. node=zone-node-1, announcement=ann-0001, zones=3' >\"$LOG_DIR/zone-node-1.log\"; printf '%s\\n' 'fanout subscriber received announcement. node=zone-node-2, announcement=ann-0001, zones=3' >\"$LOG_DIR/zone-node-2.log\"; runner_scenario_announcement_id ZW-D1-subscribers failure ann-0001 'fanout subscriber received announcement' zone-node-1.log zone-node-2.log; [[ $status == 0 ]]\n"
        + "status=0; printf '%s\\n' 'fanout subscriber received announcement. node=zone-node-1, announcement=ann-0001, zones=3' >\"$LOG_DIR/zone-node-1.log\"; printf '%s\\n' 'fanout subscriber received announcement. node=zone-node-2, announcement=ann-0002, zones=3' >\"$LOG_DIR/zone-node-2.log\"; runner_scenario_announcement_id ZW-D1-spots failure ann-0001 'fanout subscriber received announcement' zone-node-1.log zone-node-2.log; [[ $status == 1 ]]\n"
        + "status=0; printf '%s\\n' 'fanout subscriber received announcement. node=zone-node-3, announcement=ann-0001, zones=3' >\"$LOG_DIR/zone-node-3.log\"; runner_scenario_announcement_id ZW-D2 failure ann-0001 'fanout subscriber received announcement' zone-node-3.log; [[ $status == 0 ]]\n"
        + "status=0; printf '%s\\n' 'fanout subscriber received announcement. node=zone-node-3, announcement=ann-00010, zones=3' >\"$LOG_DIR/zone-node-3.log\"; runner_scenario_announcement_id ZW-D2 failure ann-0001 'fanout subscriber received announcement' zone-node-3.log; [[ $status == 1 ]]\n";

    [Fact]
    public void ZoneWorld_Bot_Spawn_Evidence_Follows_Completed_Join()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        var actors = Path.Combine(
            sampleRoot,
            "Server",
            "ZoneNode",
            "Infrastructure",
            "ZLink",
            "Actors"
        );
        var spots = Path.Combine(
            sampleRoot,
            "Server",
            "ZoneNode",
            "Infrastructure",
            "ZLink",
            "Spots"
        );
        var bootstrap = ReadSource(Path.Combine(actors, "BotSpawner.cs"));
        var zoneSpot = ReadSource(Path.Combine(spots, "ZoneSpot.cs"));
        var joined = zoneSpot.IndexOf("ValueTask OnJoinedActorAsync(", StringComparison.Ordinal);
        var stateEntered = zoneSpot.IndexOf(
            "_state.Enter(enter.PlayerId",
            joined,
            StringComparison.Ordinal
        );
        var spawnEvidence = zoneSpot.IndexOf("bot spawned. bot=", joined, StringComparison.Ordinal);

        Assert.DoesNotContain("bot spawned. bot=", bootstrap, StringComparison.Ordinal);
        Assert.True(joined >= 0 && stateEntered > joined && spawnEvidence > stateEntered);
    }

    [Fact]
    public void ZoneWorld_Bot_Boundary_Is_Observed_After_Destination_Maintenance()
    {
        var source = ReadSource(
            Path.Combine(ResolveSampleRoot("ZoneWorld"), "Client", "Scenarios.cs")
        );
        var method = ZoneWorldMethodBody(source, "F4BotReversesOnRejection");
        var maintenanceApplied = method.IndexOf("await enabledObserved;", StringComparison.Ordinal);
        var boundaryObserved = method.IndexOf(
            ".Connector.WaitFor<ZoneStateNotify>()",
            StringComparison.Ordinal
        );
        Assert.Contains(
            "position + ZoneWorldSpec.BotStep >= ZoneWorldSpec.ZoneSplit",
            method,
            StringComparison.Ordinal
        );

        Assert.True(
            maintenanceApplied >= 0 && boundaryObserved > maintenanceApplied,
            "the destination maintenance status must arrive before the boundary observation"
        );
    }

    [Fact]
    public void ZoneWorld_Uses_The_Framework_Request_Deadline()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        foreach (var role in new[] { "Gateway", "Ops", "ZoneNode" })
        {
            var source = ReadSource(Path.Combine(sampleRoot, "Server", role, "Program.cs"));
            // A sample-only deadline equal to the owner lease TTL can expire
            // before Location observes a crash and retires its connection intent.
            Assert.DoesNotContain("DefaultRequestTimeout", source, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void ZoneWorld_Uses_One_Physical_Mesh_Per_Mesh_Participant()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        var repositoryRoot = Path.GetFullPath(Path.Combine(ResolveDotnetRoot(), "..", "..", ".."));
        var fixturePath = Path.Combine(
            repositoryRoot,
            "framework",
            "doc",
            "framework",
            "common",
            "sample",
            "fixtures",
            "channel-topology.json"
        );
        using var fixture = JsonDocument.Parse(ReadSource(fixturePath));
        var zoneWorld = fixture.RootElement.GetProperty("samples").GetProperty("ZoneWorld");
        Assert.Equal(
            new[] { "zoneworld.mesh" },
            zoneWorld
                .GetProperty("routeMeshes")
                .EnumerateArray()
                .Select(static value => value.GetString()!)
                .ToArray()
        );
        Assert.False(
            zoneWorld.GetProperty("channels").TryGetProperty("zoneworld.actors", out _),
            "Actor routing is the Object API, not a ChannelName."
        );
        Assert.Equal(
            "RouteMesh",
            zoneWorld.GetProperty("channelKinds").GetProperty("zoneworld.zones").GetString()
        );
        Assert.Equal(
            "RouteMesh",
            zoneWorld.GetProperty("channelKinds").GetProperty("zoneworld.report").GetString()
        );

        var participants = new[]
        {
            Path.Combine(sampleRoot, "Server", "Gateway", "Program.cs"),
            Path.Combine(sampleRoot, "Server", "Ops", "Program.cs"),
            Path.Combine(sampleRoot, "Server", "ZoneNode", "Program.cs"),
        };

        foreach (var participant in participants)
        {
            var source = ReadSource(participant);
            Assert.Equal(1, source.Split("AddRouteMesh(", StringSplitOptions.None).Length - 1);
            Assert.Contains(
                "AddRouteMesh(ZoneWorldNames.MeshName)",
                source,
                StringComparison.Ordinal
            );
            Assert.DoesNotContain("AddRequestHandler<", source, StringComparison.Ordinal);
            Assert.DoesNotContain("AddSendHandler<", source, StringComparison.Ordinal);
        }

        var zoneNode = ReadSource(participants[2]);
        var gateway = ReadSource(participants[0]);
        var ops = ReadSource(participants[1]);
        var settings = ReadSource(
            Path.Combine(sampleRoot, "Server", "Configuration", "ZoneWorldSettings.cs")
        );
        var runner = ReadSource(Path.Combine(sampleRoot, "run_sample.sh"));
        Assert.Contains(
            "Channel(ZoneWorldNames.ZoneChannel).Server()",
            zoneNode,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "Channel(ZoneWorldNames.ZoneChannel).Client()",
            gateway,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "Channel(ZoneWorldNames.ReportChannel).Client()",
            gateway,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "Channel(ZoneWorldNames.ZoneChannel).Client()",
            ops,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Channel(ZoneWorldNames.ReportChannel).Client()",
            zoneNode,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Channel(ZoneWorldNames.ReportChannel).Server()",
            ops,
            StringComparison.Ordinal
        );
        Assert.Contains(
            NormalizeWhitespace("Objects().Server()"),
            NormalizeWhitespace(zoneNode),
            StringComparison.Ordinal
        );
        Assert.Contains("AddHandlerGroup(HandlerGroups.Ops)", ops, StringComparison.Ordinal);
        Assert.Contains(".EnablePublisher()", ops, StringComparison.Ordinal);
        Assert.Contains(".EnableSubscriber()", zoneNode, StringComparison.Ordinal);
        Assert.DoesNotContain(
            ".Connect(shared.BroadcastEndpoint)",
            zoneNode,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("BroadcastEndpoint", ops + zoneNode, StringComparison.Ordinal);
        Assert.DoesNotContain("BroadcastEndpoint", settings, StringComparison.Ordinal);
        Assert.DoesNotContain("broadcastEndpoint", runner, StringComparison.Ordinal);
        Assert.Contains("zlink_sample_pick_ports 10", runner, StringComparison.Ordinal);

        // The third ZoneNode role is the documented classic pub/sub-only
        // subscriber. It returns before RouteMesh configuration and is not a
        // second physical mesh exception.
        Assert.Contains("if (!hostsZones)", zoneNode, StringComparison.Ordinal);
        Assert.Contains(
            NormalizeWhitespace("options.AddFanoutChannel"),
            NormalizeWhitespace(zoneNode),
            StringComparison.Ordinal
        );
    }

    [Fact]
    public void ZoneWorld_Enables_Key_Transitions_And_Persists_Process_Logs()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        var participants = new[]
        {
            Path.Combine(sampleRoot, "Server", "Gateway", "Program.cs"),
            Path.Combine(sampleRoot, "Server", "Ops", "Program.cs"),
            Path.Combine(sampleRoot, "Server", "ZoneNode", "Program.cs"),
        };

        foreach (var participant in participants)
        {
            var source = ReadSource(participant);
            Assert.Contains(
                ".Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal)",
                source,
                StringComparison.Ordinal
            );
            Assert.DoesNotContain(
                ".Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Errors)",
                source,
                StringComparison.Ordinal
            );
        }

        var runner = ReadSource(Path.Combine(sampleRoot, "run_sample.sh"));
        Assert.Contains("\"$@\" >>\"$LOG_DIR/$name.log\" 2>&1 &", runner, StringComparison.Ordinal);
    }

    [Fact]
    public void ZoneWorld_Uses_Global_Actor_Routes_After_Membership_Callbacks()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        var playerSession = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "Gateway",
                "Infrastructure",
                "ZLink",
                "Sessions",
                "PlayerSession.cs"
            )
        );
        var botSpawner = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Actors",
                "BotSpawner.cs"
            )
        );
        var spot = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Spots",
                "ZoneSpot.cs"
            )
        );
        var actorHandlers = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Spots",
                "Handlers",
                "PlayerMoveHandlers.cs"
            )
        );

        Assert.DoesNotContain("Dictionary<string, PlayerActor>", spot, StringComparison.Ordinal);
        // ZoneChanged is emitted only after the target Zone Spot's Actor Join completion.
        // That callback owns the relocated Actor and its bound session; ordinary fanout below
        // must still resolve the current Actor owner through the global route.
        Assert.Contains(
            NormalizeWhitespace("actor.Context.BoundSession.Send(new ZoneChangedNotify"),
            NormalizeWhitespace(spot),
            StringComparison.Ordinal
        );
        // The sample resolves the owner per delivery through the fluent call, so the
        // send spans two lines. Pin the call itself rather than a single-line form.
        Assert.Contains(".SendToActor(playerId, message)", spot, StringComparison.Ordinal);
        Assert.Contains("PlayerZoneStateDeliveryHandler", actorHandlers, StringComparison.Ordinal);
        Assert.Contains(
            "PlayerWorldAnnouncementDeliveryHandler",
            actorHandlers,
            StringComparison.Ordinal
        );
        Assert.Contains(
            NormalizeWhitespace("actor.Context.BoundSession"),
            NormalizeWhitespace(actorHandlers),
            StringComparison.Ordinal
        );
        Assert.Contains(
            ".GetOrCreate(playerId, ZoneWorldNames.PlayerActorType)",
            playerSession,
            StringComparison.Ordinal
        );
        Assert.Contains(
            NormalizeWhitespace("spots.GetOrCreate(zoneId, ZoneWorldNames.ZoneSpotType)"),
            NormalizeWhitespace(botSpawner),
            StringComparison.Ordinal
        );
        Assert.Contains(
            ".GetOrCreate(route.PlayerId, ZoneWorldNames.PlayerActorType)",
            botSpawner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("RequestToNode(", playerSession, StringComparison.Ordinal);
        Assert.DoesNotContain("SendToNode(", botSpawner, StringComparison.Ordinal);
    }

    [Fact]
    public void ZoneWorld_Relocation_Gate_Requires_Owner_And_Message_Follow_Evidence()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        var scenarios = ReadSource(Path.Combine(sampleRoot, "Client", "Scenarios.cs"));
        var support = ReadSource(Path.Combine(sampleRoot, "Client", "ScenarioSupport.cs"));
        var contracts = ReadSource(
            Path.Combine(sampleRoot, "Shared", "Contracts", "ZoneWorldMessages.cs")
        );
        var gateway = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "Gateway",
                "Infrastructure",
                "ZLink",
                "Sessions",
                "PlayerSession.cs"
            )
        );
        var entrySpot = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Spots",
                "ZoneEntrySpot.cs"
            )
        );
        var movement = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Spots",
                "Handlers",
                "PlayerMoveHandlers.cs"
            )
        );
        var zoneSpot = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Spots",
                "ZoneSpot.cs"
            )
        );
        var runner = ReadSource(Path.Combine(sampleRoot, "run_sample.sh"));

        Assert.Contains(
            "[\"ZW-B3\"] = B3ActorGenerationPreserved",
            scenarios,
            StringComparison.Ordinal
        );
        Assert.Contains("[\"ZW-B5\"] = B5MessageFollowOneWay", scenarios, StringComparison.Ordinal);
        Assert.Contains(
            "[\"ZW-B6\"] = B6MessageFollowRequest",
            scenarios,
            StringComparison.Ordinal
        );
        Assert.Contains("SelectPairAsync", scenarios, StringComparison.Ordinal);
        Assert.Contains(
            "before.ObjectGeneration == after.ObjectGeneration",
            scenarios,
            StringComparison.Ordinal
        );
        Assert.Contains("RequestMessageFollowProbeAsync", scenarios, StringComparison.Ordinal);
        Assert.Contains("SendMessageFollowProbeAsync", scenarios, StringComparison.Ordinal);
        Assert.Contains(
            NormalizeWhitespace("connector.Send(new MessageFollowProbeMsg"),
            NormalizeWhitespace(support),
            StringComparison.Ordinal
        );
        Assert.Contains(
            NormalizeWhitespace("connector.Request(new MessageFollowProbeReq"),
            NormalizeWhitespace(support),
            StringComparison.Ordinal
        );
        Assert.Contains("record MessageFollowProbeMsg", contracts, StringComparison.Ordinal);
        Assert.Contains("record MessageFollowProbeReq", contracts, StringComparison.Ordinal);
        Assert.Contains("record EnterZoneReq", contracts, StringComparison.Ordinal);
        Assert.DoesNotContain("record EnterZoneMsg", contracts, StringComparison.Ordinal);
        Assert.Contains("new EnterZoneReq(", entrySpot, StringComparison.Ordinal);
        Assert.Contains("new EnterZoneReq(", movement, StringComparison.Ordinal);
        Assert.Contains("request.Decode<EnterZoneReq>()", zoneSpot, StringComparison.Ordinal);
        Assert.Contains("nameof(MessageFollowProbeMsg)", gateway, StringComparison.Ordinal);
        Assert.Contains("nameof(MessageFollowProbeReq)", gateway, StringComparison.Ordinal);
        Assert.DoesNotContain("dispatch.CanReply", gateway, StringComparison.Ordinal);
        Assert.Contains(
            "message-follow-one-way completed actor=",
            scenarios,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "message-follow-request completed actor=",
            scenarios,
            StringComparison.Ordinal
        );
        Assert.Contains("ZW-B2 ZW-B3 ZW-B5 ZW-B6 ZW-B7 ZW-F2", runner, StringComparison.Ordinal);
        Assert.Contains("ZW-B1 ZW-B2 ZW-B3 ZW-B4 ZW-B5 ZW-B6", runner, StringComparison.Ordinal);
        Assert.Contains("pass ZW-B5", runner, StringComparison.Ordinal);
        Assert.Contains("pass ZW-B6", runner, StringComparison.Ordinal);
        Assert.Contains("payload=", runner, StringComparison.Ordinal);
        Assert.Contains("one_way_hits\" -eq 1", runner, StringComparison.Ordinal);
        Assert.Contains("request_hits\" -eq 1", runner, StringComparison.Ordinal);
        Assert.DoesNotContain("ZW-B6 remains withheld", runner, StringComparison.Ordinal);
    }

    [Fact]
    public void ZoneWorld_Maintenance_Uses_Target_Admission_And_Same_Zone_Only()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        var scenarios = ReadSource(Path.Combine(sampleRoot, "Client", "Scenarios.cs"));
        Assert.Contains(
            "[\"ZW-E2\"] = E2MaintenanceBlocksNewEntry",
            scenarios,
            StringComparison.Ordinal
        );
        Assert.Contains("[\"ZW-E3\"] = E3SameZoneMoveAllowed", scenarios, StringComparison.Ordinal);
        Assert.Contains(
            "[\"ZW-E4\"] = E4SameNodeDifferentZoneRejected",
            scenarios,
            StringComparison.Ordinal
        );
        Assert.Contains("AdjacentZonePairs", scenarios, StringComparison.Ordinal);
        Assert.Contains("node.Zones.Contains(pair.Source", scenarios, StringComparison.Ordinal);
        Assert.Contains("MoveRejectReasons.ZoneMaintenance", scenarios, StringComparison.Ordinal);
    }

    [Fact]
    public void ZoneWorld_Uses_Capacity_Placement_Without_Zone_To_Node_Fixtures()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        var topology = ReadSource(
            Path.Combine(sampleRoot, "Server", "Configuration", "ZoneTopology.cs")
        );
        var bootstrap = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Actors",
                "BotSpawner.cs"
            )
        );
        var fanout = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Handlers",
                "FanoutSubscribers.cs"
            )
        );
        var program = ReadSource(Path.Combine(sampleRoot, "Server", "ZoneNode", "Program.cs"));

        Assert.DoesNotContain("ZonesOf(", topology, StringComparison.Ordinal);
        Assert.DoesNotContain("NodeOf(", topology, StringComparison.Ordinal);
        Assert.Contains(
            "foreach (var zoneId in ZoneTopology.Zones)",
            bootstrap,
            StringComparison.Ordinal
        );
        Assert.Contains("var zones = census.ZoneIds", fanout, StringComparison.Ordinal);
        Assert.Contains(".StableTypeLimit(node.ZoneCapacity)", program, StringComparison.Ordinal);
        Assert.Contains(
            "census.ZoneIds.Count != settings.ZoneCapacity",
            bootstrap,
            StringComparison.Ordinal
        );
    }

    [Fact]
    public void ZoneWorld_Same_Zone_Move_Uses_Update_Position_Message_Boundary()
    {
        var sampleRoot = ResolveSampleRoot("ZoneWorld");
        var messages = ReadSource(
            Path.Combine(sampleRoot, "Shared", "Contracts", "ZoneWorldMessages.cs")
        );
        var movement = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Spots",
                "Handlers",
                "PlayerMoveHandlers.cs"
            )
        );
        var handlers = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Spots",
                "Handlers",
                "ZoneSpotHandlers.cs"
            )
        );
        var spot = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "ZoneNode",
                "Infrastructure",
                "ZLink",
                "Spots",
                "ZoneSpot.cs"
            )
        );

        Assert.Contains("record UpdatePositionMsg", messages, StringComparison.Ordinal);
        Assert.Contains("IZLinkSpotClient spots", movement, StringComparison.Ordinal);
        Assert.Contains("SendToSpot(", movement, StringComparison.Ordinal);
        Assert.Contains("new UpdatePositionMsg", movement, StringComparison.Ordinal);
        Assert.DoesNotContain("spot.UpdatePosition(", movement, StringComparison.Ordinal);
        Assert.Contains(
            "ZLinkSpotPacketHandler(nameof(UpdatePositionMsg))",
            handlers,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "IZLinkSpotPacketHandler<ZoneSpot, UpdatePositionMsg>",
            handlers,
            StringComparison.Ordinal
        );
        Assert.Contains("ApplyPositionUpdate", spot, StringComparison.Ordinal);
    }
}
