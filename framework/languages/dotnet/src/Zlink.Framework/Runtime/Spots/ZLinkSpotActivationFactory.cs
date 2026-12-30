using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Timers;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkSpotActivationFactory(
    IServiceProvider services,
    ZLinkFrameworkRuntime runtime,
    ZLinkFrameworkRegistration frameworkRegistration,
    ZLinkSpotNodeRegistration registration,
    IZLinkBackendSpotNode node,
    string spotChannelName,
    ZLinkTimerScheduler timerScheduler
)
{
    public async ValueTask<ZLinkSpotActivationCreateResult> CreateAsync(
        Type spotType,
        IZLinkBackendSpot nativeSpot,
        string spotId,
        ZLinkMessage request,
        CancellationToken cancellationToken,
        bool durableCreation = false,
        Func<ZLinkSpotActivation, bool>? onActivationCreated = null
    ) =>
        await CreateUserSpotAsync(
                spotType,
                nativeSpot,
                spotId,
                request,
                invokeCreate: true,
                cancellationToken,
                durableCreation: durableCreation,
                onActivationCreated: onActivationCreated
            )
            .ConfigureAwait(false);

    internal async ValueTask<ZLinkSpotActivation> CreateForRelocationAsync(
        Type spotType,
        IZLinkBackendSpot nativeSpot,
        string spotId,
        CancellationToken cancellationToken,
        IReadOnlyList<ZLinkRelocationLogicalTimer>? logicalTimers = null,
        Func<ZLinkSpotActivation, bool>? onActivationCreated = null
    )
    {
        var creationTerm = runtime.CurrentLocationExecutionTerm;
        var createdAttempt = runtime.CurrentLocationAttemptNumber;
        var activation = (
            await CreateUserSpotAsync(
                    spotType,
                    nativeSpot,
                    spotId,
                    ZLinkMessage.Empty,
                    invokeCreate: false,
                    cancellationToken,
                    logicalTimers,
                    onActivationCreated: onActivationCreated
                )
                .ConfigureAwait(false)
        ).Activation;
        activation.SetExecutionIncarnation(creationTerm, createdAttempt);
        return activation;
    }

    private async ValueTask<ZLinkSpotActivationCreateResult> CreateUserSpotAsync(
        Type spotType,
        IZLinkBackendSpot nativeSpot,
        string spotId,
        ZLinkMessage request,
        bool invokeCreate,
        CancellationToken cancellationToken,
        IReadOnlyList<ZLinkRelocationLogicalTimer>? logicalTimers = null,
        bool durableCreation = false,
        Func<ZLinkSpotActivation, bool>? onActivationCreated = null
    )
    {
        AsyncServiceScope spotScope = default;
        var scopeCreated = false;
        var ownsNativeSpot = onActivationCreated is null;
        ZLinkUserSpotActivation? activation = null;
        try
        {
            spotScope = services.CreateAsyncScope();
            scopeCreated = true;
            activation = new ZLinkUserSpotActivation(
                runtime,
                spotScope,
                nativeSpot,
                spotId,
                node.RoutingId,
                registration.SpotNodeName,
                spotChannelName,
                frameworkRegistration.DefaultRequestTimeout,
                registration.UserSpotFactoryOptions.TryGetValue(spotType, out var userSpotOptions)
                    ? userSpotOptions.ExecutionMode
                    : ZLinkUserSpotExecutionMode.SpotWide,
                userSpotOptions?.RelocationCoordinationMode
                    ?? ZLinkSpotRelocationCoordinationMode.FrameworkManaged,
                restoreLogicalTimers: !invokeCreate,
                timerScheduler: timerScheduler
            );
            if (onActivationCreated is not null)
            {
                if (!onActivationCreated(activation))
                {
                    activation = null;
                    cancellationToken.ThrowIfCancellationRequested();
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        $"SPOT '{spotId}' creation was discarded before preparation completed."
                    );
                }
                ownsNativeSpot = true;
            }

            IZLinkSpot spot;
            try
            {
                spot = (IZLinkSpot)
                    ActivatorUtilities.CreateInstance(
                        spotScope.ServiceProvider,
                        spotType,
                        activation
                    );
            }
            catch (Exception cause)
                when (durableCreation && !cancellationToken.IsCancellationRequested)
            {
                throw new ZLinkCreationApplicationException(cause);
            }

            activation.AttachSpot(spot);

            var response = ZLinkSpotCreateResponse.Accept();
            async ValueTask Initialize(CancellationToken ct)
            {
                await activation
                    .ConfigureAsync(
                        frameworkRegistration.ScannedHandlerCatalog.SpotHandlers,
                        spot.Configure,
                        logicalTimers,
                        ct
                    )
                    .ConfigureAwait(false);
                await activation.BindDescriptorsAsync(ct).ConfigureAwait(false);
                response = invokeCreate
                    ? await activation
                        .InitializeAsync(request, ct, durableCreation)
                        .ConfigureAwait(false)
                    : ZLinkSpotCreateResponse.Accept();
            }
            if (invokeCreate)
                await activation
                    ._serial.PrepareActivationAsync(Initialize, cancellationToken)
                    .ConfigureAwait(false);
            else
            {
                await activation._serial.BeginTargetPreparationAsync().ConfigureAwait(false);
                await activation
                    ._serial.ExecuteTargetPreparationAsync(
                        (_, ct) => Initialize(ct),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            return new ZLinkSpotActivationCreateResult(activation, response);
        }
        catch (Exception initializationFailure)
        {
            initializationFailure = ConfigurationFailure(initializationFailure);
            var failures = new ZLinkFailureCollector(initializationFailure);
            if (activation is null)
            {
                if (scopeCreated)
                    await failures.CaptureAsync(spotScope.DisposeAsync).ConfigureAwait(false);
                if (ownsNativeSpot)
                    await failures.CaptureAsync(nativeSpot.DisposeAsync).ConfigureAwait(false);
            }
            else
            {
                await failures.CaptureAsync(activation.DisposeAsync).ConfigureAwait(false);
            }

            failures.ThrowIfAny();
            throw new InvalidOperationException(
                "Unreachable after startup cleanup failure propagation."
            );
        }
    }

    public async ValueTask<ZLinkSpotActivation> CreateInstanceAsync(
        Type spotType,
        IZLinkBackendSpot nativeSpot,
        string spotId,
        CancellationToken cancellationToken,
        bool restoreLogicalTimers = false,
        IReadOnlyList<ZLinkRelocationLogicalTimer>? logicalTimers = null,
        bool relocationTarget = false,
        Func<ZLinkSpotActivation, bool>? onActivationCreated = null
    )
    {
        AsyncServiceScope spotScope = default;
        var scopeCreated = false;
        var ownsNativeSpot = onActivationCreated is null;
        ZLinkInstanceSpotActivation? activation = null;
        try
        {
            spotScope = services.CreateAsyncScope();
            scopeCreated = true;
            activation = new ZLinkInstanceSpotActivation(
                runtime,
                spotScope,
                nativeSpot,
                spotId,
                node.RoutingId,
                registration.SpotNodeName,
                spotChannelName,
                frameworkRegistration.DefaultRequestTimeout,
                restoreLogicalTimers: restoreLogicalTimers,
                timerScheduler: timerScheduler
            );
            if (onActivationCreated is not null)
            {
                if (!onActivationCreated(activation))
                {
                    activation = null;
                    cancellationToken.ThrowIfCancellationRequested();
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        $"Instance Spot '{spotId}' creation was discarded before preparation completed."
                    );
                }
                ownsNativeSpot = true;
            }
            var spot = (IZLinkInstanceSpot)
                ActivatorUtilities.CreateInstance(spotScope.ServiceProvider, spotType, activation);
            activation.AttachInstanceSpot(spot);
            async ValueTask Configure(CancellationToken ct)
            {
                await activation
                    .ConfigureAsync(
                        frameworkRegistration.ScannedHandlerCatalog.SpotHandlers,
                        spot.Configure,
                        logicalTimers,
                        ct
                    )
                    .ConfigureAwait(false);
                await activation.BindDescriptorsAsync(ct).ConfigureAwait(false);
            }
            if (relocationTarget)
            {
                await activation._serial.BeginTargetPreparationAsync().ConfigureAwait(false);
                // OnInitialize runs under the publication seal after the authority commit.
                await activation
                    ._serial.ExecuteTargetPreparationAsync(
                        (_, ct) => Configure(ct),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            else
                await activation
                    ._serial.PrepareActivationAsync(
                        async ct =>
                        {
                            await Configure(ct).ConfigureAwait(false);
                            await activation.InitializeAsync(ct).ConfigureAwait(false);
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            return activation;
        }
        catch (Exception initializationFailure)
        {
            initializationFailure = ConfigurationFailure(initializationFailure);
            var failures = new ZLinkFailureCollector(initializationFailure);
            if (activation is null)
            {
                if (scopeCreated)
                    await failures.CaptureAsync(spotScope.DisposeAsync).ConfigureAwait(false);
                if (ownsNativeSpot)
                    await failures.CaptureAsync(nativeSpot.DisposeAsync).ConfigureAwait(false);
            }
            else
            {
                await failures.CaptureAsync(activation.DisposeAsync).ConfigureAwait(false);
            }

            failures.ThrowIfAny();
            throw new InvalidOperationException(
                "Unreachable after Instance Spot startup cleanup failure propagation."
            );
        }
    }

    internal static Exception ConfigurationFailure(Exception failure) =>
        failure is ZLinkConfigurationException configuration
            ? new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                configuration.Message,
                innerException: configuration
            )
            : failure;
}

internal readonly record struct ZLinkSpotActivationCreateResult(
    ZLinkSpotActivation Activation,
    ZLinkSpotCreateResponse Response
);
