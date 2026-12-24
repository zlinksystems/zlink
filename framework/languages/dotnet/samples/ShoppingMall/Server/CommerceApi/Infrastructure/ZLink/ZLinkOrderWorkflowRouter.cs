using ShoppingMall.Server.CommerceApi.Ports.Outbound;
using ShoppingMall.Server.Configuration;
using ShoppingMall.Shared.Contracts;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Spots;

namespace ShoppingMall.Server.CommerceApi.Infrastructure.ZLink;

internal sealed class ZLinkOrderWorkflowRouter(
    IZLinkSpotClient spots,
    ILogger<ZLinkOrderWorkflowRouter> logger
) : IOrderWorkflowRouter
{
    public async ValueTask<OrderState> StartAsync(
        StartOrderWorkflowReq command,
        CancellationToken cancellationToken
    )
    {
        var response = await RequestWithRetryAsync<StartOrderWorkflowReq, StartOrderWorkflowRes>(
            command.OrderId,
            command,
            cancellationToken
        );
        return response.State;
    }

    public async ValueTask<OrderState> ContinueAsync(
        ContinueOrderWorkflowReq command,
        CancellationToken cancellationToken
    )
    {
        var response = await RequestWithRetryAsync<
            ContinueOrderWorkflowReq,
            ContinueOrderWorkflowRes
        >(command.OrderId, command, cancellationToken);
        return response.State;
    }

    public async ValueTask<OrderState> RebuildProjectionAsync(
        RebuildOrderProjectionReq command,
        CancellationToken cancellationToken
    )
    {
        var response = await RequestWithRetryAsync<
            RebuildOrderProjectionReq,
            RebuildOrderProjectionRes
        >(command.OrderId, command, cancellationToken);
        return response.State;
    }

    public async ValueTask<OrderState> PrepareInventoryReservedCheckpointAsync(
        StartOrderWorkflowReq command,
        CancellationToken cancellationToken
    )
    {
        var response = await Request(
                command.OrderId,
                new PrepareInventoryReservedCheckpointReq(command)
            )
            .Async<StartOrderWorkflowRes>(cancellationToken);
        return response.State;
    }

    // --8<-- [start:doc-sm-api-request]
    private IZLinkSpotRequestCall Request<TMessage>(string orderId, TMessage command) =>
        spots
            .RequestToSpot(orderId, command)
            // The first command cold-activates the order owner. Existing
            // orders use the authority already published for this SpotId.
            .InstanceSpot(SampleNames.OrderWorkflowSpotType)
            .InMesh(SampleNames.MeshName);

    // --8<-- [end:doc-sm-api-request]

    private async ValueTask<TResponse> RequestWithRetryAsync<TMessage, TResponse>(
        string orderId,
        TMessage command,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await Request(orderId, command)
                .Timeout(SampleTimings.WorkflowTimeout)
                .Async<TResponse>(cancellationToken);
        }
        catch (ZLinkFrameworkException exception)
            when (exception.Kind
                    is ZLinkFrameworkErrorKind.Unavailable
                        or ZLinkFrameworkErrorKind.ShuttingDown
            )
        {
            await Task.Delay(SampleTimings.WorkflowRetryDelay, cancellationToken);
            logger.LogInformation(
                "shoppingmall-request requested-again order={OrderId} request={RequestType} kind={ErrorKind}",
                orderId,
                typeof(TMessage).Name,
                exception.Kind
            );
            return await Request(orderId, command)
                .Timeout(SampleTimings.WorkflowTimeout)
                .Async<TResponse>(cancellationToken);
        }
    }
}
