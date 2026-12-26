using Xunit;

namespace Zlink.Framework.SampleRegressionTests;

public sealed partial class RegressionTests
{
    [Fact]
    public void DeliveryDispatch_Client_Answers_Offers_Before_Awaiting_Create_Response()
    {
        var scenario = ReadSource(
            Path.Combine(
                ResolveSampleRoot("DeliveryDispatch"),
                "Client",
                "DeliveryDispatchClientScenario.cs"
            )
        );

        foreach (
            var methodName in new[] { "RunSuccessfulDeliveryAsync", "RunReassignedDeliveryAsync" }
        )
        {
            var methodStart = scenario.IndexOf(
                $"ValueTask {methodName}(",
                StringComparison.Ordinal
            );
            Assert.True(methodStart >= 0);
            var nextMethod = scenario.IndexOf(
                "ValueTask ",
                methodStart + 1,
                StringComparison.Ordinal
            );
            var method =
                nextMethod < 0 ? scenario[methodStart..] : scenario[methodStart..nextMethod];
            var createStarted = method.IndexOf(
                "var createdTask = http.Post(",
                StringComparison.Ordinal
            );
            var decisionSent = method.IndexOf(".Send(", StringComparison.Ordinal);
            var createCompleted = method.IndexOf(
                "var created = await createdTask;",
                StringComparison.Ordinal
            );

            Assert.True(
                createStarted >= 0
                    && decisionSent > createStarted
                    && createCompleted > decisionSent,
                $"{methodName} must answer the stream offer before awaiting the HTTP response"
            );
        }
    }

    [Fact]
    public void DeliveryDispatch_Uses_One_Role_Specific_Mesh_Per_Host_And_Scanned_Channel_Handlers()
    {
        var sampleRoot = ResolveSampleRoot("DeliveryDispatch");
        var hosts = Directory
            .EnumerateFiles(
                Path.Combine(sampleRoot, "Server"),
                "*HostFactory.cs",
                SearchOption.AllDirectories
            )
            .ToArray();

        Assert.Equal(5, hosts.Length);
        foreach (var host in hosts)
        {
            var source = ReadSource(host);
            Assert.Equal(1, source.Split("AddRouteMesh(", StringSplitOptions.None).Length - 1);
            var expectedMesh =
                host.Contains("CustomerGateway", StringComparison.Ordinal)
                || host.Contains("Tracking", StringComparison.Ordinal)
                    ? "AddRouteMesh(SampleNames.CustomerMeshName)"
                    : "AddRouteMesh(SampleNames.CourierMeshName)";
            Assert.Contains(expectedMesh, source, StringComparison.Ordinal);
            Assert.DoesNotContain("AddRequestHandler<", source, StringComparison.Ordinal);
            Assert.DoesNotContain("AddSendHandler<", source, StringComparison.Ordinal);
        }

        var dispatch = ReadSource(
            Path.Combine(sampleRoot, "Server", "Dispatch", "DispatchServerHostFactory.cs")
        );
        var tracking = ReadSource(
            Path.Combine(sampleRoot, "Server", "Tracking", "TrackingServerHostFactory.cs")
        );
        Assert.Contains(
            "AddHandlerGroup(SampleNames.DispatchChannel)",
            dispatch,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "AddHandlerGroup(SampleNames.TrackingRouteChannel)",
            tracking,
            StringComparison.Ordinal
        );
        Assert.Contains("mesh.Objects().Client()", dispatch, StringComparison.Ordinal);
        Assert.Contains("mesh.Objects().Client()", tracking, StringComparison.Ordinal);
        Assert.Contains(
            "var dispatchChannel = options.AddClientServerChannel(SampleNames.DispatchChannel)",
            dispatch,
            StringComparison.Ordinal
        );
        Assert.Contains("dispatchChannel.Client()", dispatch, StringComparison.Ordinal);
        Assert.Contains("dispatchChannel.Server()", dispatch, StringComparison.Ordinal);
        Assert.Contains(
            NormalizeWhitespace(
                "AddClientServerChannel(SampleNames.TrackingRouteChannel).Server()"
            ),
            NormalizeWhitespace(tracking),
            StringComparison.Ordinal
        );
    }

    [Fact]
    public void DeliveryDispatch_Client_Gate_Verifies_Status_Arrival_Order()
    {
        var sampleRoot = ResolveSampleRoot("DeliveryDispatch");
        var scenario = ReadSource(
            Path.Combine(sampleRoot, "Client", "DeliveryDispatchClientScenario.cs")
        );
        var worker = ReadSource(
            Path.Combine(sampleRoot, "Server", "Dispatch", "DispatchWorker.cs")
        );

        Assert.Contains(
            "WaitForSequence<DeliveryStatusNotify>()",
            scenario,
            StringComparison.Ordinal
        );
        Assert.Contains("ExpectNone<OfferDeliveryNotify>()", scenario, StringComparison.Ordinal);
        Assert.Contains("Status: DeliveryStatus.Assigned", scenario, StringComparison.Ordinal);
        Assert.Contains("Status: DeliveryStatus.Reassigned", scenario, StringComparison.Ordinal);
        Assert.Contains("Status: DeliveryStatus.Reassigned", scenario, StringComparison.Ordinal);
        Assert.DoesNotContain("WaitForStatusSequenceAsync(", scenario, StringComparison.Ordinal);
        Assert.DoesNotContain("ExpectNoPushAsync(", scenario, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "var assignedWait = WaitForStatusAsync",
            scenario,
            StringComparison.Ordinal
        );
        Assert.Contains("if (offer.CandidateIndex == 0)", worker, StringComparison.Ordinal);
    }

    [Fact]
    public void DeliveryDispatch_Offer_Deadline_Starts_After_Status_Publish()
    {
        var sampleRoot = ResolveSampleRoot("DeliveryDispatch");
        var worker = ReadSource(
            Path.Combine(sampleRoot, "Server", "Dispatch", "DispatchWorker.cs")
        );

        var normalizedWorker = NormalizeWhitespace(worker);
        var firstPublish = normalizedWorker.IndexOf(
            NormalizeWhitespace(
                "await statusPublisher.PublishAsync(request, DeliveryStatus.Assigned"
            ),
            StringComparison.Ordinal
        );
        var firstOffer = normalizedWorker.IndexOf(
            NormalizeWhitespace(
                "var attempt = offers.Offer(request, 0, SampleTimings.CourierDecisionTimeout)"
            ),
            StringComparison.Ordinal
        );
        var firstSend = normalizedWorker.IndexOf(
            NormalizeWhitespace("await courierOffers.OfferAsync(request, courierId, attempt"),
            StringComparison.Ordinal
        );
        Assert.True(firstPublish >= 0 && firstPublish < firstOffer && firstOffer < firstSend);

        var reassignPublish = normalizedWorker.IndexOf(
            NormalizeWhitespace(
                "await statusPublisher.PublishAsync(offer.Request, DeliveryStatus.Reassigned"
            ),
            StringComparison.Ordinal
        );
        var reassignOffer = normalizedWorker.IndexOf(
            NormalizeWhitespace(
                "var attempt = offers.Offer(offer.Request, nextIndex, SampleTimings.CourierDecisionTimeout)"
            ),
            StringComparison.Ordinal
        );
        var reassignSend = normalizedWorker.IndexOf(
            NormalizeWhitespace("await courierOffers.OfferAsync(offer.Request, courierId, attempt"),
            StringComparison.Ordinal
        );
        Assert.True(
            reassignPublish >= 0 && reassignPublish < reassignOffer && reassignOffer < reassignSend
        );
    }

    [Fact]
    public void DeliveryDispatch_Runner_Uses_Isolated_Docker_Redis_And_Location_Store()
    {
        var sampleRoot = ResolveSampleRoot("DeliveryDispatch");
        var shellRunner = ReadSource(Path.Combine(sampleRoot, "run_sample.sh"));
        var powershellRunner = ReadSource(Path.Combine(sampleRoot, "run_sample.ps1"));
        var readme = ReadSource(Path.Combine(sampleRoot, "README.ko.md"));
        var topology = ReadSource(
            Path.Combine(sampleRoot, "Server", "Configuration", "SampleTopology.cs")
        );

        Assert.DoesNotContain(
            "if [[ -z \"${DELIVERYDISPATCH_REDIS_ENDPOINT:-}\" ]]",
            shellRunner,
            StringComparison.Ordinal
        );
        AssertShellRunnerUsesLocationDockerHelper(shellRunner);
        Assert.Contains("write_role_config", shellRunner, StringComparison.Ordinal);
        Assert.Contains("deliverydispatch=completed", shellRunner, StringComparison.Ordinal);
        Assert.Contains(
            "deliverydispatch-reassignment=completed",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "wait_log_count \"client server-evidence completion\" \"deliverydispatch-server-evidence=completed\" \"${LOG_DIR}/client.log\" 1",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("message flow", shellRunner, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(
            "SAMPLE_LOG_DIR=\"${RUN_DIR}/sample-logs\"",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("FLOW_LOG_DIR", shellRunner, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "DELIVERYDISPATCH_STARTUP_DELAY_SECONDS",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "DELIVERYDISPATCH_STARTUP_SETTLE_SECONDS",
            shellRunner,
            StringComparison.Ordinal
        );

        Assert.DoesNotContain(
            "if (-not $env:DELIVERYDISPATCH_REDIS_ENDPOINT)",
            powershellRunner,
            StringComparison.Ordinal
        );
        AssertPowerShellRunnerUsesLocationDockerHelper(powershellRunner);
        Assert.Contains("Write-RoleConfig", powershellRunner, StringComparison.Ordinal);
        Assert.Contains("deliverydispatch=completed", powershellRunner, StringComparison.Ordinal);
        Assert.Contains(
            "deliverydispatch-reassignment=completed",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Wait-DeliveryDispatchLogCount \"client server-evidence completion\" $clientLog \"deliverydispatch-server-evidence=completed\" 1",
            powershellRunner,
            StringComparison.Ordinal
        );
        // Common sample §10.1 requires every route and both courier actor routes.
        foreach (
            var node in new[]
            {
                "tracking",
                "customer-gateway",
                "courier-session",
                "courier-node-1",
                "courier-node-2",
                "dispatch",
            }
        )
        {
            Assert.Contains(
                $"\"deliverydispatch-ready kind=route node={node}\" \"${{LOG_DIR}}/{node}.log\" 1",
                shellRunner,
                StringComparison.Ordinal
            );
            Assert.Contains(
                $"(Join-Path $LogDir \"{node}.out.log\") \"deliverydispatch-ready kind=route node={node}\" 1",
                powershellRunner,
                StringComparison.Ordinal
            );
        }
        foreach (var node in new[] { "courier-node-1", "courier-node-2" })
        {
            Assert.Contains(
                $"\"deliverydispatch-ready kind=actor-route node=dispatch target={node}\" \"${{LOG_DIR}}/dispatch.log\" 1",
                shellRunner,
                StringComparison.Ordinal
            );
            Assert.Contains(
                $"(Join-Path $LogDir \"dispatch.out.log\") \"deliverydispatch-ready kind=actor-route node=dispatch target={node}\" 1",
                powershellRunner,
                StringComparison.Ordinal
            );
        }
        Assert.DoesNotContain("message flow", powershellRunner, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(
            "$SampleLogDir = Join-Path $RunDir \"sample-logs\"",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "Join-Path $ScriptDir \"logs\"",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "DELIVERYDISPATCH_STARTUP_DELAY_SECONDS",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "DELIVERYDISPATCH_STARTUP_SETTLE_SECONDS",
            powershellRunner,
            StringComparison.Ordinal
        );

        // The topology is bound from the role's configuration file, not pieced together from
        // the environment
        // (framework/doc/framework/common/sample-e2e-configuration-policy.ko.md §2.3).
        Assert.Contains("SampleTopologyOptions", topology, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "Environment.GetEnvironmentVariable",
            topology,
            StringComparison.Ordinal
        );
        foreach (
            var hostFactory in Directory.EnumerateFiles(
                Path.Combine(sampleRoot, "Server"),
                "*HostFactory.cs",
                SearchOption.AllDirectories
            )
        )
        {
            AssertLocationStoreHost(ReadSource(hostFactory));
        }

        Assert.Contains("Location server", readme, StringComparison.Ordinal);
        Assert.Contains("Location server endpoint", readme, StringComparison.Ordinal);
        Assert.Contains("`run_sample.sh`와 `run_sample.ps1`", readme, StringComparison.Ordinal);
        Assert.Contains("AssignDeliveryMsg", readme, StringComparison.Ordinal);
        Assert.DoesNotContain("`AssignDelivery`", readme, StringComparison.Ordinal);
    }

    [Fact]
    public void DeliveryDispatch_Contracts_Match_Common_Role_Model()
    {
        var sampleRoot = ResolveSampleRoot("DeliveryDispatch");
        var readme = ReadSource(Path.Combine(sampleRoot, "README.ko.md"));
        var shellRunner = ReadSource(Path.Combine(sampleRoot, "run_sample.sh"));
        var powershellRunner = ReadSource(Path.Combine(sampleRoot, "run_sample.ps1"));
        var topology = ReadSource(
            Path.Combine(sampleRoot, "Server", "Configuration", "SampleTopology.cs")
        );
        var messages = ReadSource(Path.Combine(sampleRoot, "Shared", "Contracts", "Messages.cs"));
        var courierBinder = ReadSource(
            Path.Combine(sampleRoot, "Server", "CourierSession", "CourierSessionBinder.cs")
        );
        var courierOffers = ReadSource(
            Path.Combine(sampleRoot, "Server", "Dispatch", "DispatchZLinkAdapters.cs")
        );
        var customerSession = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "CustomerGateway",
                "SubscribeDeliverySessionHandler.cs"
            )
        );
        var customerStatusHandler = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "CustomerGateway",
                "Spots",
                "EntrySpot",
                "Handlers",
                "DeliveryStatusUpdatedHandler.cs"
            )
        );
        var customerAccess = ReadSource(
            Path.Combine(sampleRoot, "Server", "CustomerGateway", "CustomerActorAccess.cs")
        );
        var courierEntrySpot = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "CourierActorNode",
                "Spots",
                "EntrySpot",
                "EntrySpot.cs"
            )
        );
        var customerEntrySpot = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "CustomerGateway",
                "Spots",
                "EntrySpot",
                "CustomerEntrySpot.cs"
            )
        );
        var clientScenario = ReadSource(
            Path.Combine(sampleRoot, "Client", "DeliveryDispatchClientScenario.cs")
        );

        Assert.Contains("record AssignDeliveryMsg", messages, StringComparison.Ordinal);
        Assert.DoesNotContain("record FindCourierActorReq", messages, StringComparison.Ordinal);
        Assert.DoesNotContain("record FindCustomerActorReq", messages, StringComparison.Ordinal);
        Assert.Contains("record DeliveryStatusUpdatedMsg", messages, StringComparison.Ordinal);
        Assert.Contains("record DeliveryStatusChangedReq", messages, StringComparison.Ordinal);
        Assert.Contains("record DeliveryStatusNotify", messages, StringComparison.Ordinal);
        Assert.Contains("long OccurredAtUnixMs", messages, StringComparison.Ordinal);
        Assert.DoesNotContain("DateTimeOffset OccurredAt", messages, StringComparison.Ordinal);
        Assert.Contains("record BindCourierSessionReq", messages, StringComparison.Ordinal);
        Assert.Contains("record BindCourierSessionRes", messages, StringComparison.Ordinal);
        Assert.DoesNotContain("ActorRef", messages, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "record DeliveryStatusUpdatedRes",
            messages,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("record BindCourierReq", messages, StringComparison.Ordinal);
        Assert.DoesNotContain("record BindCourierRes", messages, StringComparison.Ordinal);
        Assert.DoesNotContain("record ReassignDelivery", messages, StringComparison.Ordinal);
        Assert.Contains(
            ".GetOrCreate(courierId, SampleNames.CourierActorType)",
            courierBinder,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("RequestToNode(", courierBinder, StringComparison.Ordinal);
        Assert.Contains(".SendToActor(", courierOffers, StringComparison.Ordinal);
        Assert.Contains("FindAsync(customerId", customerAccess, StringComparison.Ordinal);
        Assert.Contains("GetOrCreate(", customerAccess, StringComparison.Ordinal);
        Assert.DoesNotContain("CustomerActorDirectory", customerAccess, StringComparison.Ordinal);
        Assert.DoesNotContain("RequireRef(", customerAccess, StringComparison.Ordinal);
        Assert.DoesNotContain("FindAsync(", courierEntrySpot, StringComparison.Ordinal);
        Assert.DoesNotContain("FindAsync(", customerEntrySpot, StringComparison.Ordinal);
        Assert.Contains("actors.Register(actor)", courierEntrySpot, StringComparison.Ordinal);
        Assert.Contains("actors.Register(actor)", customerEntrySpot, StringComparison.Ordinal);
        Assert.Contains("actors.FindAsync(CustomerId", customerSession, StringComparison.Ordinal);
        Assert.Contains("actors.EnsureAsync(CustomerId", customerSession, StringComparison.Ordinal);
        Assert.Contains(
            NormalizeWhitespace(
                "IZLinkSpotPacketHandler<CustomerEntrySpot, DeliveryStatusUpdatedMsg>"
            ),
            NormalizeWhitespace(customerStatusHandler),
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(".Actor.ObjectGeneration", clientScenario, StringComparison.Ordinal);
        Assert.Contains(
            "WaitForSequence<DeliveryStatusNotify>()",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "ExpectNone<OfferDeliveryNotify>()",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains("ZlinkStreamAssert.Ensure", clientScenario, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "WaitForStatusSequenceAsync(",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "deliverydispatch-courier bound courier={CourierId}",
            courierBinder,
            StringComparison.Ordinal
        );
        foreach (var courier in new[] { "courier-a", "courier-b" })
        {
            Assert.Contains(
                $"\"deliverydispatch-courier bound courier={courier}\" \"${{LOG_DIR}}/courier-session.log\" 1",
                shellRunner,
                StringComparison.Ordinal
            );
            Assert.Contains(
                $"(Join-Path $LogDir \"courier-session.out.log\") \"deliverydispatch-courier bound courier={courier}\" 1",
                powershellRunner,
                StringComparison.Ordinal
            );
        }
        Assert.DoesNotContain("CourierGateway", readme, StringComparison.Ordinal);
        Assert.DoesNotContain("deliverydispatch.courier", readme, StringComparison.Ordinal);
        Assert.DoesNotContain("courier-gateway", shellRunner, StringComparison.Ordinal);
        Assert.DoesNotContain("courier-gateway", powershellRunner, StringComparison.Ordinal);
        Assert.DoesNotContain("DELIVERYDISPATCH_COURIER_ROUTE", topology, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "DELIVERYDISPATCH_CUSTOMER_ROUTE",
            topology,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "DELIVERYDISPATCH_COURIER_ROUTE",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "DELIVERYDISPATCH_CUSTOMER_ROUTE",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "DELIVERYDISPATCH_COURIER_ROUTE",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "DELIVERYDISPATCH_CUSTOMER_ROUTE",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.False(Directory.Exists(Path.Combine(sampleRoot, "Server", "CourierGateway")));
    }

    [Fact]
    public void DeliveryDispatch_CourierSession_Bind_Registers_Binder_And_Replies_To_Client()
    {
        var sampleRoot = ResolveSampleRoot("DeliveryDispatch");
        var courierSessionBinder = ReadSource(
            Path.Combine(sampleRoot, "Server", "CourierSession", "CourierSessionBinder.cs")
        );
        var courierSessionHandler = ReadSource(
            Path.Combine(sampleRoot, "Server", "CourierSession", "BindCourierSessionHandler.cs")
        );
        var courierSessionHost = ReadSource(
            Path.Combine(sampleRoot, "Server", "CourierSession", "CourierSessionHostFactory.cs")
        );

        Assert.Contains(
            ".GetOrCreate(courierId, SampleNames.CourierActorType)",
            courierSessionBinder,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "new EnsureCourierActorReq(courierId)",
            courierSessionBinder,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "context.Actors.BindOrGetAsync",
            courierSessionBinder,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "builder.Services.AddSingleton<CourierSessionBinder>()",
            courierSessionHost,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "await binder.BindAsync(request.CourierId",
            courierSessionHandler,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "context.Client.Reply(bound).Async()",
            courierSessionHandler,
            StringComparison.Ordinal
        );
    }

    [Fact]
    public void DeliveryDispatch_Dispatch_Uses_Readiness_Health_Without_Business_Request_Retry()
    {
        var sampleRoot = ResolveSampleRoot("DeliveryDispatch");
        var dispatchHost = ReadSource(
            Path.Combine(sampleRoot, "Server", "Dispatch", "DispatchServerHostFactory.cs")
        );
        var dispatchAdapters = ReadSource(
            Path.Combine(sampleRoot, "Server", "Dispatch", "DispatchZLinkAdapters.cs")
        );
        var dispatchWorker = ReadSource(
            Path.Combine(sampleRoot, "Server", "Dispatch", "DispatchWorker.cs")
        );

        Assert.Contains("IZLinkLocationReadiness", dispatchHost, StringComparison.Ordinal);
        Assert.Contains("readiness.IsPeerReadyAsync", dispatchHost, StringComparison.Ordinal);
        Assert.DoesNotContain("HasReadyCourierRouteAsync", dispatchHost, StringComparison.Ordinal);
        Assert.Contains(
            "StatusCodes.Status503ServiceUnavailable",
            dispatchHost,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "new FindCourierActorReq(\"__health__\")",
            dispatchHost,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("RequestWithRetryAsync", dispatchAdapters, StringComparison.Ordinal);
        Assert.DoesNotContain("Task.Delay(100", dispatchAdapters, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "catch (Exception error)",
            dispatchAdapters,
            StringComparison.Ordinal
        );
        // The worker may not manufacture a courier timeout of its own — the deadline is a row in
        // the offer store, swept by a timer. It *may* catch around the sweeper and the queue pump,
        // because a supervision loop that dies on one bad delivery stops sweeping every other one.
        Assert.DoesNotContain("courier timeout", dispatchWorker, StringComparison.Ordinal);
        // Actor location is resolved by the framework. Dispatch does not select a physical node.
        Assert.Contains("SendToActor(", dispatchAdapters, StringComparison.Ordinal);
        // The offer is one-way and the decision comes back as its own message (common sample spec
        // §7.4). A request/reply offer would hold the courier node's serial queue open for as long
        // as the courier takes to answer, so the shape is asserted here, not just the behaviour.
        Assert.Contains("SendToActor(", dispatchAdapters, StringComparison.Ordinal);
        Assert.DoesNotContain("SendToSpot(", dispatchAdapters, StringComparison.Ordinal);
        Assert.DoesNotContain("OfferDeliveryReq", dispatchAdapters, StringComparison.Ordinal);
        Assert.DoesNotContain("OfferDeliveryRes ", dispatchAdapters, StringComparison.Ordinal);
        Assert.Contains("DeliveryOfferStore", dispatchWorker, StringComparison.Ordinal);

        // The shell is not the sample's configuration system: every role reads one file it is
        // given with --config, and no application file reads the environment
        // (framework/doc/framework/common/sample-e2e-configuration-policy.ko.md §2).
        foreach (
            var file in Directory.EnumerateFiles(sampleRoot, "*.cs", SearchOption.AllDirectories)
        )
        {
            if (
                file.Contains(
                    $"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}",
                    StringComparison.Ordinal
                )
                || file.Contains(
                    $"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}",
                    StringComparison.Ordinal
                )
            )
            {
                continue;
            }

            Assert.DoesNotContain(
                "Environment.GetEnvironmentVariable",
                ReadSource(file),
                StringComparison.Ordinal
            );
        }

        var runner = ReadSource(Path.Combine(sampleRoot, "run_sample.sh"));
        Assert.DoesNotContain("export DELIVERYDISPATCH_DISPATCH", runner, StringComparison.Ordinal);
        Assert.Contains("--config", runner, StringComparison.Ordinal);
        Assert.Contains("OfferDeadlineSweeper", dispatchWorker, StringComparison.Ordinal);

        // Nothing on the courier node may wait for the courier's decision.
        var courierActor = ReadSource(
            Path.Combine(sampleRoot, "Server", "CourierActorNode", "CourierActor.cs")
        );
        Assert.DoesNotContain("TaskCompletionSource", courierActor, StringComparison.Ordinal);
        Assert.Contains(
            NormalizeWhitespace("RequestAsync<DeliveryStatusChangedReq, DeliveryStatusChangedRes>"),
            NormalizeWhitespace(dispatchAdapters),
            StringComparison.Ordinal
        );
    }
}
