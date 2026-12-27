using Xunit;

namespace Zlink.Framework.SampleRegressionTests;

public sealed partial class RegressionTests
{
    [Fact]
    public void ShoppingMall_Uses_One_Physical_Mesh_And_Instance_Spot_Owners()
    {
        var sampleRoot = ResolveSampleRoot("ShoppingMall");
        var hosts = new[]
        {
            Path.Combine(sampleRoot, "Server", "CommerceApi", "Program.cs"),
            Path.Combine(
                sampleRoot,
                "Server",
                "OrderWorkflow",
                "OrderWorkflowServerHostFactory.cs"
            ),
        };

        foreach (var host in hosts)
        {
            var source = ReadSource(host);
            Assert.Equal(1, source.Split("AddRouteMesh(", StringSplitOptions.None).Length - 1);
            Assert.Contains("AddRouteMesh(SampleNames.MeshName)", source, StringComparison.Ordinal);
            Assert.Contains("AddHandlersFromAssemblyOf", source, StringComparison.Ordinal);
            Assert.DoesNotContain("AddRequestHandler<", source, StringComparison.Ordinal);
            Assert.DoesNotContain("AddSendHandler<", source, StringComparison.Ordinal);
        }

        var api = ReadSource(hosts[0]);
        var workflow = ReadSource(hosts[1]);
        Assert.Contains("mesh.Objects().Client()", api, StringComparison.Ordinal);
        Assert.Contains(
            "AddInstanceSpotFactory<OrderWorkflowSpot>",
            workflow,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("OrderWorkflowChannel", api, StringComparison.Ordinal);
        Assert.DoesNotContain("OrderWorkflowChannel", workflow, StringComparison.Ordinal);
    }

    [Fact]
    public void ShoppingMall_Runner_Uses_Isolated_Docker_Redis_And_Redis_Stores()
    {
        var sampleRoot = ResolveSampleRoot("ShoppingMall");
        var shellRunner = ReadSource(Path.Combine(sampleRoot, "run_sample.sh"));
        var powershellRunner = ReadSource(Path.Combine(sampleRoot, "run_sample.ps1"));
        var topology = ReadSource(
            Path.Combine(sampleRoot, "Server", "Configuration", "SampleNames.cs")
        );
        var commerceApi = ReadSource(
            Path.Combine(sampleRoot, "Server", "CommerceApi", "Program.cs")
        );
        var commerceWorkflowPorts = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "CommerceApi",
                "Ports",
                "Outbound",
                "WorkflowPorts.cs"
            )
        );
        var commerceWorkflowRouter = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "CommerceApi",
                "Infrastructure",
                "ZLink",
                "ZLinkOrderWorkflowRouter.cs"
            )
        );
        var workflowHostFactory = ReadSource(
            Path.Combine(sampleRoot, "Server", "OrderWorkflow", "OrderWorkflowServerHostFactory.cs")
        );
        var workflowService = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "OrderWorkflow",
                "Application",
                "OrderWorkflow",
                "OrderWorkflowService.cs"
            )
        );
        var workflowSelfCheck = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "OrderWorkflow",
                "Application",
                "SelfCheck",
                "OrderWorkflowSelfCheckService.cs"
            )
        );
        var workflowSpot = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "OrderWorkflow",
                "Infrastructure",
                "ZLink",
                "Spots",
                "OrderWorkflowSpot",
                "OrderWorkflowSpot.cs"
            )
        );
        var startUseCase = ReadSource(
            Path.Combine(
                sampleRoot,
                "Server",
                "CommerceApi",
                "Application",
                "OrderWorkflow",
                "StartOrderUseCase.cs"
            )
        );
        var messages = ReadSource(Path.Combine(sampleRoot, "Shared", "Contracts", "Messages.cs"));
        var clientScenario = ReadSource(
            Path.Combine(sampleRoot, "Client", "ShoppingMallClientScenario.cs")
        );
        var stores = ReadSource(
            Path.Combine(sampleRoot, "Server", "Shared", "Store", "RedisCommerceStores.cs")
        );
        var readme = ReadSource(Path.Combine(sampleRoot, "README.ko.md"));

        Assert.Contains(
            "RUN_ID=\"$(basename \"${RUN_DIR}\")-$$-${RANDOM}\"",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "SAMPLE_LOG_DIR=\"${RUN_DIR}/sample-logs\"",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "SHOPPINGMALL_LOG_DIR=\"${SAMPLE_LOG_DIR}\"",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "SHOPPINGMALL_REDIS_KEY_PREFIX=\"shoppingmall:dotnet:${RUN_ID}:\"",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "REDIS_CONTAINER=\"zlink-shoppingmall-dotnet-redis-${RUN_ID}\"",
            shellRunner,
            StringComparison.Ordinal
        );
        AssertShellRunnerUsesRedisDockerHelper(
            shellRunner,
            "zlink-shoppingmall-dotnet-redis",
            "SHOPPINGMALL_REDIS_ENDPOINT"
        );
        AssertShellRunnerUsesLocationDockerHelper(shellRunner);
        Assert.DoesNotContain("SHOPPINGMALL_BASE_PORT", shellRunner, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "${SHOPPINGMALL_API_A_HTTP_URL:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_API_B_HTTP_URL:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_API_A_ROUTE_ENDPOINT:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_API_B_ROUTE_ENDPOINT:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_WORKFLOW_A_HTTP_URL:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_WORKFLOW_B_HTTP_URL:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_WORKFLOW_A_ROUTE_ENDPOINT:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_WORKFLOW_B_ROUTE_ENDPOINT:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_WORKFLOW_A_SPOT_ENDPOINT:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_WORKFLOW_A_SPOT_ROUTER_ENDPOINT:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_WORKFLOW_B_SPOT_ENDPOINT:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_WORKFLOW_B_SPOT_ROUTER_ENDPOINT:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "${SHOPPINGMALL_REDIS_KEY_PREFIX:-",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("${SHOPPINGMALL_LOG_DIR:-", shellRunner, StringComparison.Ordinal);
        Assert.DoesNotContain("SHOPPINGMALL_STORE_DIR", shellRunner, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "rm -f \"${SHOPPINGMALL_LOG_DIR}\"/*.log",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "SHOPPINGMALL_STARTUP_DELAY_SECONDS",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains("shoppingmall=completed", shellRunner, StringComparison.Ordinal);
        Assert.Contains("/self-check/assert", shellRunner, StringComparison.Ordinal);
        Assert.Contains("grep -q '\"passed\":true'", shellRunner, StringComparison.Ordinal);
        Assert.Contains(
            "wait_log_contains commerce-evidence \"${LOG_DIR}/api-a.log\" \"shoppingmall-evidence order=\"",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("message flow", shellRunner, StringComparison.OrdinalIgnoreCase);

        Assert.Contains(
            "$RunId = \"$PID-$([Guid]::NewGuid().ToString('N'))\"",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "$SampleLogDir = Join-Path $RunDir \"sample-logs\"",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "$ports = New-SamplePorts -Count 8 -BasePort 0",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "$SHOPPINGMALL_LOG_DIR = $SampleLogDir",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "$SHOPPINGMALL_REDIS_KEY_PREFIX = \"shoppingmall:dotnet:${RunId}:\"",
            powershellRunner,
            StringComparison.Ordinal
        );
        AssertPowerShellRunnerUsesRedisDockerHelper(
            powershellRunner,
            "zlink-shoppingmall-dotnet-redis"
        );
        AssertPowerShellRunnerUsesLocationDockerHelper(powershellRunner);
        Assert.DoesNotContain("Set-DefaultEnv", powershellRunner, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "$SHOPPINGMALL_BASE_PORT",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "$SHOPPINGMALL_STORE_DIR",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "SHOPPINGMALL_STARTUP_DELAY_SECONDS",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "[Parameter(Mandatory = $true)][hashtable]$WorkflowUrls",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "$sourceInstanceId = [string]$result.SourceInstanceId",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "$WorkflowUrls.ContainsKey($sourceInstanceId)",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Where-Object { $_.Key -ne $sourceInstanceId }",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "\"workflow-a\" = $SHOPPINGMALL_WORKFLOW_A_HTTP_URL",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "\"workflow-b\" = $SHOPPINGMALL_WORKFLOW_B_HTTP_URL",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "$url -eq $WorkflowUrls[0]",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "/self-check/relocation/$relocationOrderId/arm",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "await selfChecks.ArmPlannedRelocationReplayAsync(orderId, cancellationToken);",
            workflowHostFactory,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Wait-ShoppingMallLogExactCount \"replayed\" @((Join-Path $LogDir \"workflow-a.out.log\"), (Join-Path $LogDir \"workflow-b.out.log\")) \"shoppingmall-order replayed order=\" 1",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Wait-ShoppingMallLogContains \"client-completed\" (Join-Path $SampleLogDir \"client.log\") \"shoppingmall=completed\"",
            powershellRunner,
            StringComparison.Ordinal
        );
        foreach (var node in new[] { "workflow-a", "workflow-b" })
        {
            Assert.Contains(
                $"wait_log_contains {node}-order \"${{LOG_DIR}}/{node}.log\" \"shoppingmall-order started order=\"",
                shellRunner,
                StringComparison.Ordinal
            );
            Assert.Contains(
                $"Wait-ShoppingMallLogContains \"{node}-order\" (Join-Path $LogDir \"{node}.out.log\") \"shoppingmall-order started order=\"",
                powershellRunner,
                StringComparison.Ordinal
            );
        }
        Assert.Contains("/self-check/assert", powershellRunner, StringComparison.Ordinal);
        Assert.Contains("if (-not $assertion.Passed)", powershellRunner, StringComparison.Ordinal);
        Assert.Contains(
            "throw \"ShoppingMall server evidence assertion failed.\"",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Wait-ShoppingMallLogContains \"commerce-evidence\" (Join-Path $LogDir \"api-a.out.log\") \"shoppingmall-evidence order=\"",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("message flow", powershellRunner, StringComparison.OrdinalIgnoreCase);

        Assert.Contains("RedisEndpoint", topology, StringComparison.Ordinal);
        Assert.Contains("RedisKeyPrefix", topology, StringComparison.Ordinal);
        Assert.Contains(
            "OrderWorkflowSpotType = \"shoppingmall.order-workflow\"",
            topology,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "Environment.GetEnvironmentVariable",
            topology,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("SHOPPINGMALL_STORE_DIR", topology, StringComparison.Ordinal);
        Assert.Contains("new RedisCommerceStores(topology)", commerceApi, StringComparison.Ordinal);
        Assert.Contains(
            "new RedisCommerceStores(topology)",
            workflowHostFactory,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "/self-check/workflow/inventory-reserved",
            commerceApi,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "/self-check/workflow/inventory-reserved",
            workflowHostFactory,
            StringComparison.Ordinal
        );
        Assert.Contains("/orders/{orderId}/continue", commerceApi, StringComparison.Ordinal);
        Assert.Contains("/orders/{orderId}/rebuild", commerceApi, StringComparison.Ordinal);
        Assert.Contains(
            "PrepareInventoryReservedOrderUseCase",
            commerceApi,
            StringComparison.Ordinal
        );
        Assert.Contains("IOrderWorkflowRouter", commerceWorkflowPorts, StringComparison.Ordinal);
        Assert.Contains(
            "PrepareInventoryReservedCheckpointReq",
            commerceWorkflowRouter,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("ZLinkHttpClient", commerceWorkflowRouter, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "var cart = await commerce.GetCartAsync",
            commerceApi,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("ReserveIdempotencyAsync", commerceApi, StringComparison.Ordinal);
        Assert.Contains(
            "evidence.StartedIdempotencyCount == 8",
            commerceApi,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("ForOrderId", commerceApi, StringComparison.Ordinal);
        Assert.DoesNotContain("ownersDiffer", commerceApi, StringComparison.Ordinal);
        Assert.DoesNotContain("OwnerInstanceId", clientScenario, StringComparison.Ordinal);
        Assert.DoesNotContain("OwnerInstanceId", stores, StringComparison.Ordinal);
        Assert.DoesNotContain("ServerAssertionReq", messages, StringComparison.Ordinal);
        Assert.DoesNotContain("ServerAssertionRes", messages, StringComparison.Ordinal);
        Assert.Contains("record StartOrderRes", messages, StringComparison.Ordinal);
        Assert.Contains(
            NormalizeWhitespace(
                "public sealed record StartOrderRes(string OrderId, OrderState State);"
            ),
            NormalizeWhitespace(messages),
            StringComparison.Ordinal
        );
        Assert.Contains("string SourceCommandId,", messages, StringComparison.Ordinal);
        Assert.Contains(
            NormalizeWhitespace(
                "public sealed record ContinueOrderWorkflowReq(string OrderId, string SourceCommandId);"
            ),
            NormalizeWhitespace(messages),
            StringComparison.Ordinal
        );
        Assert.Contains(
            NormalizeWhitespace(
                "public sealed record RebuildOrderProjectionReq(string OrderId, string SourceCommandId);"
            ),
            NormalizeWhitespace(messages),
            StringComparison.Ordinal
        );
        Assert.Contains(
            "internal sealed record ServerAssertionReq",
            commerceApi,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("ServerAssertionReq", clientScenario, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "StartOrderWorkflowToInventoryReq",
            messages,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "StartOrderWorkflowToInventoryRes",
            messages,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "StartOrderWorkflowToInventoryRouteHandler",
            commerceWorkflowRouter,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("StartToInventoryAsync", workflowService, StringComparison.Ordinal);
        Assert.Contains(
            "OrderWorkflowSelfCheckService",
            workflowHostFactory,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "AddInstanceSpotFactory<OrderWorkflowSpot>",
            workflowHostFactory,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "PrepareInventoryReservedCheckpointReq",
            workflowSpot,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "ContinueUntilInventoryReservedAsync(command.OrderId, cancellationToken)",
            workflowSelfCheck,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "RequestToSpot(orderId, command)",
            commerceWorkflowRouter,
            StringComparison.Ordinal
        );
        Assert.Contains(
            ".InstanceSpot(SampleNames.OrderWorkflowSpotType)",
            commerceWorkflowRouter,
            StringComparison.Ordinal
        );
        Assert.Contains("CloseIfTerminal", workflowSpot, StringComparison.Ordinal);
        Assert.Contains(
            "new RebuildOrderProjectionReq(orderId",
            commerceApi,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "state => CloseIfTerminalAsync(state, CancellationToken.None)",
            workflowSpot,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "CloseOrderWorkflowForPlannedRelocation",
            messages,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("OrderNotClosed", workflowHostFactory, StringComparison.Ordinal);
        Assert.Contains(
            "Context.CloseAsync(cancellationToken)",
            workflowSpot,
            StringComparison.Ordinal
        );
        Assert.Contains(
            ".InMesh(SampleNames.MeshName)",
            commerceWorkflowRouter,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("GetOrCreate(", commerceWorkflowRouter, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "IZLinkSpotManager",
            commerceWorkflowRouter,
            StringComparison.Ordinal
        );
        Assert.Contains("IZLinkInstanceSpot", workflowSpot, StringComparison.Ordinal);
        Assert.Contains("IZLinkInstanceSpotContext", workflowSpot, StringComparison.Ordinal);
        Assert.DoesNotContain("OnCreateAsync", workflowSpot, StringComparison.Ordinal);
        Assert.Contains("StartAndContinueAsync", workflowService, StringComparison.Ordinal);
        Assert.DoesNotContain("ContinueAfterStartAsync", workflowSpot, StringComparison.Ordinal);
        Assert.Contains(
            "await workflows.StartAsync(command, cancellationToken)",
            startUseCase,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("ForwardStartAsync", startUseCase, StringComparison.Ordinal);
        Assert.Contains(
            "Task.WhenAll(concurrentA, concurrentB)",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "concurrentAResult.OrderId == concurrentBResult.OrderId",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "/orders/order-resume-001/continue",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "resumed.State.ReservationId == \"reservation-order-resume-001\"",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "resumed.State.PaymentId == \"payment-order-resume-001\"",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "/orders/order-repair-001/rebuild",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("/self-check/", clientScenario, StringComparison.Ordinal);
        Assert.Contains(
            "OrderStatuses.InventoryReserved",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "OrderStatuses.PaymentAuthorized",
            clientScenario,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "SaveProjectionFromEventsAsync(stored, cancellationToken)",
            workflowService,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "static status => status is OrderStatus.Confirmed or OrderStatus.Failed",
            workflowService,
            StringComparison.Ordinal
        );
        Assert.Contains("CancellationToken.None", workflowService, StringComparison.Ordinal);
        Assert.Contains(
            "ContinueWorkflowInBackgroundAsync",
            workflowService,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "catch (OrderStreamVersionConflictException)",
            workflowService,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "throw new OrderStreamVersionConflictException",
            stores,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "if (aggregate.HasProcessedSourceCommand(command.SourceCommandId))",
            workflowService,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "await commerce.MarkIdempotencyStartedAsync(command.IdempotencyKey, cancellationToken);",
            workflowService,
            StringComparison.Ordinal
        );
        Assert.Contains(
            NormalizeWhitespace(
                "OrderContractMapper.ToContract(await SaveProjectionFromEventsAsync(stored, cancellationToken))"
            ),
            NormalizeWhitespace(workflowService),
            StringComparison.Ordinal
        );
        Assert.Contains(
            "OrderStatus.PaymentFailed => await ReleaseInventoryAsync",
            workflowService,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "OrderStatus.InventoryReleased => aggregate.FailAfterInventoryRelease",
            workflowService,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "public sealed class RedisCommerceStores",
            stores,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "ConnectionMultiplexer.Connect(topology.RedisEndpoint)",
            stores,
            StringComparison.Ordinal
        );
        Assert.Contains("topology.RedisKeyPrefix", stores, StringComparison.Ordinal);
        Assert.Contains(
            NormalizeWhitespace("_database.LockTakeAsync"),
            NormalizeWhitespace(stores),
            StringComparison.Ordinal
        );
        Assert.Contains("ReserveInventoryCommand command", stores, StringComparison.Ordinal);
        Assert.Contains("ReleaseInventoryCommand command", stores, StringComparison.Ordinal);
        Assert.Contains("AuthorizePaymentCommand command", stores, StringComparison.Ordinal);
        Assert.Contains(
            "state.Reservations.TryGetValue(command.ReservationId",
            stores,
            StringComparison.Ordinal
        );
        Assert.Contains("InventoryReservationLine", stores, StringComparison.Ordinal);
        Assert.Contains(
            NormalizeWhitespace(
                "state.Inventory[line.Sku] = state.Inventory.GetValueOrDefault(line.Sku) + line.Quantity"
            ),
            NormalizeWhitespace(stores),
            StringComparison.Ordinal
        );
        Assert.Contains(
            "state.Payments.ContainsKey(command.PaymentId)",
            stores,
            StringComparison.Ordinal
        );
        Assert.Contains("AcquireLockAsync(cancellationToken)", stores, StringComparison.Ordinal);
        Assert.Contains("Task.Delay(10, cancellationToken)", stores, StringComparison.Ordinal);
        Assert.DoesNotContain("File.ReadAllText", stores, StringComparison.Ordinal);
        Assert.DoesNotContain("File.WriteAllText", stores, StringComparison.Ordinal);
        Assert.DoesNotContain("FileStream", stores, StringComparison.Ordinal);

        Assert.Contains(
            "주문 이벤트 스트림, 조회 모델, 장바구니·재고·결제·멱등 상태도 같은 Redis",
            readme,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "외부 endpoint 재사용 mode는 제공하지 않는다",
            readme,
            StringComparison.Ordinal
        );
        Assert.Contains("같은 멱등 키의 동시 시작 경쟁", readme, StringComparison.Ordinal);
        Assert.Contains("`InventoryReserved` 이후 public resume", readme, StringComparison.Ordinal);
    }

    [Fact]
    public void ShoppingMall_Domain_Does_Not_Depend_On_Transport_Configuration_Or_Storage_Format()
    {
        var sampleRoot = ResolveSampleRoot("ShoppingMall");
        var domainFiles = Directory
            .GetFiles(Path.Combine(sampleRoot, "Server"), "*.cs", SearchOption.AllDirectories)
            .Where(static path =>
                path.Contains(
                    $"{Path.DirectorySeparatorChar}Domain{Path.DirectorySeparatorChar}",
                    StringComparison.Ordinal
                )
            );

        foreach (var domainFile in domainFiles)
        {
            var source = ReadSource(domainFile);
            Assert.DoesNotContain("using ShoppingMall.Shared", source, StringComparison.Ordinal);
            Assert.DoesNotContain(
                "using ShoppingMall.Server.Configuration",
                source,
                StringComparison.Ordinal
            );
            Assert.DoesNotContain("using System.Text.Json", source, StringComparison.Ordinal);
            Assert.DoesNotContain("JsonDerivedType", source, StringComparison.Ordinal);
        }

        var mapper = ReadSource(
            Path.Combine(sampleRoot, "Server", "Shared", "Contracts", "OrderContractMapper.cs")
        );
        Assert.Contains("OrderProjectionState", mapper, StringComparison.Ordinal);
        Assert.Contains("OrderState ToContract", mapper, StringComparison.Ordinal);
    }

    [Fact]
    public void ShoppingMall_Runners_Observe_The_Same_Planned_Relocation_Evidence()
    {
        var sampleRoot = ResolveSampleRoot("ShoppingMall");
        var shellRunner = ReadSource(Path.Combine(sampleRoot, "run_sample.sh"));
        var powershellRunner = ReadSource(Path.Combine(sampleRoot, "run_sample.ps1"));

        // Both runners require the order Instance Spot to acquire target authority.
        Assert.Contains(
            "wait_relocated_order_owner \"${RELOCATION_ORDER_ID}\"",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "location.NodeRid != local.NodeRid",
            ReadSource(
                Path.Combine(
                    sampleRoot,
                    "Server",
                    "OrderWorkflow",
                    "OrderWorkflowServerHostFactory.cs"
                )
            ),
            StringComparison.Ordinal
        );
        Assert.Contains(
            "TryConsumePlannedRelocationReplayAsync",
            ReadSource(
                Path.Combine(
                    sampleRoot,
                    "Server",
                    "OrderWorkflow",
                    "Infrastructure",
                    "ZLink",
                    "Spots",
                    "OrderWorkflowSpot",
                    "OrderWorkflowSpot.cs"
                )
            ),
            StringComparison.Ordinal
        );
        Assert.Contains("/self-check/owner/$OrderId", powershellRunner, StringComparison.Ordinal);

        // Only the relocated order's initialization drives the checkpointed order to
        // Confirmed. A runner that posts the continue itself confirms the order
        // without the relocation target ever resuming it, and then races its own
        // replay-count evidence.
        Assert.Contains(
            "curl -fsS \"${SHOPPINGMALL_API_A_HTTP_URL}/orders/${order_id}\"",
            shellRunner,
            StringComparison.Ordinal
        );
        Assert.Contains(
            "Invoke-RestMethod -Method Get -Uri \"$ApiUrl/orders/$OrderId\"",
            powershellRunner,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "/orders/$OrderId/continue",
            powershellRunner,
            StringComparison.Ordinal
        );
    }
}
