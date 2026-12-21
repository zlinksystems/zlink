using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Handlers;

internal sealed class ZLinkScopedHandlerInstanceOwner(IServiceProvider services) : IAsyncDisposable
{
    // Microsoft DI shares its service-availability catalog across scopes. Keep
    // constructor selection with that catalog, never with the handler type alone:
    // different hosts can satisfy different constructors of the same handler.
    private static readonly ConditionalWeakTable<
        object,
        ConcurrentDictionary<Type, Func<IServiceProvider, object>>
    > Factories = new();

    private readonly (
        IServiceProviderIsService? Services,
        ConcurrentDictionary<Type, Func<IServiceProvider, object>> Factories
    ) _activation = GetActivationFactories(services);
    private readonly Dictionary<Type, object> _fallbackInstances = new();
    private readonly ZLinkStateLane _lane = new();
    private bool _disposed;
    private readonly List<object> _undisposed = [];
    private Task? _disposeTask;

    internal IServiceProvider Services { get; } = services;

    internal static void Prepare(IServiceProvider services, IEnumerable<Type> handlerTypes)
    {
        var activation = GetActivationFactories(services);
        foreach (var handlerType in handlerTypes)
            GetFactory(activation, handlerType);
    }

    internal void Prepare(Type handlerType) => GetFactory(handlerType);

    internal static void Validate(
        IServiceProvider services,
        IEnumerable<Type> types,
        params Type[] runtimeDependencies
    )
    {
        var available = services.GetRequiredService<IServiceProviderIsService>();
        var catalog = new ActivationServiceCatalog(available, runtimeDependencies);
        foreach (var type in types.Distinct())
            SelectConstructor(type, catalog);
    }

    private sealed class ActivationServiceCatalog(
        IServiceProviderIsService services,
        Type[] runtimeDependencies
    ) : IServiceProviderIsService, IServiceProviderIsKeyedService
    {
        public bool IsService(Type serviceType) =>
            runtimeDependencies.Contains(serviceType) || services.IsService(serviceType);

        public bool IsKeyedService(Type serviceType, object? key) =>
            services is IServiceProviderIsKeyedService keyed
                ? keyed.IsKeyedService(serviceType, key)
                : throw new InvalidOperationException(
                    "This service provider doesn't support keyed services."
                );
    }

    public THandler Resolve<THandler>()
        where THandler : class
    {
        return (THandler)Resolve(typeof(THandler));
    }

    public object Resolve(Type handlerType)
    {
        ArgumentNullException.ThrowIfNull(handlerType);

        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                ObjectDisposedException.ThrowIf(_disposed, this);

                if (_fallbackInstances.TryGetValue(handlerType, out var existing))
                    return existing;

                var created = GetFactory(handlerType)(Services);
                _fallbackInstances.Add(handlerType, created);
                return created;
            })
        );
    }

    internal sealed class DispatchActivation(
        bool requiresScope,
        bool isDisposable,
        Func<object>? createWithoutScope,
        Func<IServiceProvider, object> createWithScope
    )
    {
        internal bool RequiresScope { get; } = requiresScope;
        internal bool IsDisposable { get; } = isDisposable;

        internal object CreateWithoutScope() => createWithoutScope!();

        internal object CreateWithScope(IServiceProvider services) => createWithScope(services);
    }

    // The activation catalog is shared by every scope of one provider. A
    // dispatcher keeps the reference and reads each factory from that catalog.
    // Singleton-resolved DispatchActivation entries stay on this instance so
    // no static cache ever pins a root IServiceProvider.
    internal sealed class DispatchCatalog(
        IServiceProvider services,
        IServiceProvider? rootServices = null,
        IReadOnlyCollection<ServiceDescriptor>? serviceDescriptors = null
    )
    {
        private readonly (
            IServiceProviderIsService? Services,
            ConcurrentDictionary<Type, Func<IServiceProvider, object>> Factories
        ) _activation = GetActivationFactories(services);
        private readonly IServiceProvider? _rootServices = rootServices;
        private readonly Dictionary<Type, ServiceLifetime>? _serviceLifetimes = serviceDescriptors
            is null
            ? null
            : BuildServiceLifetimeMap(serviceDescriptors);
        private readonly ConcurrentDictionary<Type, DispatchActivation> _activations = new();

        internal object Create(IServiceProvider services, Type handlerType) =>
            GetFactory(_activation, handlerType)(services);

        internal DispatchActivation GetActivation(Type handlerType) =>
            _activations.GetOrAdd(handlerType, CompileActivation);

        private DispatchActivation CompileActivation(Type handlerType)
        {
            var scopedFactory = GetFactory(_activation, handlerType);
            var isDisposable =
                typeof(IDisposable).IsAssignableFrom(handlerType)
                || typeof(IAsyncDisposable).IsAssignableFrom(handlerType);

            if (_rootServices is null || _serviceLifetimes is null)
                return new DispatchActivation(true, isDisposable, null, scopedFactory);

            ConstructorInfo? selected;
            try
            {
                selected = SelectConstructor(handlerType, _activation.Services);
            }
            catch (InvalidOperationException)
            {
                return new DispatchActivation(true, isDisposable, null, scopedFactory);
            }

            if (selected is null)
                return new DispatchActivation(true, isDisposable, null, scopedFactory);

            var parameters = selected.GetParameters();
            var arguments = new Expression[parameters.Length];
            var requiresScope = false;

            for (var i = 0; i < parameters.Length; i++)
            {
                var parameter = parameters[i];
                var key = parameter.GetCustomAttribute<FromKeyedServicesAttribute>()?.Key;
                var parameterType = parameter.ParameterType;

                if (key is not null || IsScopeSensitiveServiceType(parameterType))
                {
                    requiresScope = true;
                    break;
                }

                var isRegistered =
                    _activation.Services is not null
                    && _activation.Services.IsService(parameterType);
                if (!isRegistered)
                {
                    if (!parameter.HasDefaultValue)
                    {
                        requiresScope = true;
                        break;
                    }
                    arguments[i] = CreateDefaultValueExpression(parameter);
                    continue;
                }

                if (
                    !TryGetLifetime(_serviceLifetimes, parameterType, out var lifetime)
                    || lifetime != ServiceLifetime.Singleton
                )
                {
                    requiresScope = true;
                    break;
                }

                var resolved = _rootServices.GetService(parameterType);
                if (resolved is null)
                {
                    if (parameter.HasDefaultValue)
                    {
                        arguments[i] = CreateDefaultValueExpression(parameter);
                        continue;
                    }
                    arguments[i] = Expression.Throw(
                        Expression.New(
                            typeof(InvalidOperationException).GetConstructor([typeof(string)])!,
                            Expression.Constant(
                                $"Unable to resolve service for type '{parameterType}' while attempting to activate '{handlerType}'."
                            )
                        ),
                        parameterType
                    );
                    continue;
                }

                arguments[i] = Expression.Constant(resolved, parameterType);
            }

            if (requiresScope)
                return new DispatchActivation(true, isDisposable, null, scopedFactory);

            var body = Expression.Convert(Expression.New(selected, arguments), typeof(object));
            var createWithoutScope = Expression.Lambda<Func<object>>(body).Compile();
            return new DispatchActivation(false, isDisposable, createWithoutScope, scopedFactory);
        }

        private static Dictionary<Type, ServiceLifetime> BuildServiceLifetimeMap(
            IReadOnlyCollection<ServiceDescriptor> descriptors
        )
        {
            var map = new Dictionary<Type, ServiceLifetime>(descriptors.Count);
            foreach (var descriptor in descriptors)
            {
                if (descriptor.IsKeyedService)
                    continue;
                // MS DI honors the last registration for a given ServiceType.
                map[descriptor.ServiceType] = descriptor.Lifetime;
            }
            return map;
        }

        private static bool TryGetLifetime(
            Dictionary<Type, ServiceLifetime> lifetimes,
            Type serviceType,
            out ServiceLifetime lifetime
        )
        {
            if (lifetimes.TryGetValue(serviceType, out lifetime))
                return true;
            if (
                serviceType.IsGenericType
                && lifetimes.TryGetValue(serviceType.GetGenericTypeDefinition(), out lifetime)
            )
                return true;
            return false;
        }

        private static bool IsScopeSensitiveServiceType(Type serviceType) =>
            serviceType == typeof(IServiceProvider)
            || serviceType == typeof(IServiceScopeFactory)
            || serviceType == typeof(IServiceProviderIsService)
            || serviceType == typeof(IServiceProviderIsKeyedService)
            || (
                serviceType.IsGenericType
                && serviceType.GetGenericTypeDefinition() == typeof(IEnumerable<>)
            );

        private static Expression CreateDefaultValueExpression(ParameterInfo parameter) =>
            parameter.DefaultValue is null
                ? Expression.Default(parameter.ParameterType)
                : Expression.Convert(
                    Expression.Constant(parameter.DefaultValue),
                    parameter.ParameterType
                );
    }

    private Func<IServiceProvider, object> GetFactory(Type handlerType) =>
        GetFactory(_activation, handlerType);

    private static Func<IServiceProvider, object> GetFactory(
        (
            IServiceProviderIsService? Services,
            ConcurrentDictionary<Type, Func<IServiceProvider, object>> Factories
        ) activation,
        Type handlerType
    ) =>
        activation.Factories.GetOrAdd(
            handlerType,
            static (type, available) => Compile(type, available),
            activation.Services
        );

    private static (
        IServiceProviderIsService? Services,
        ConcurrentDictionary<Type, Func<IServiceProvider, object>> Factories
    ) GetActivationFactories(IServiceProvider services)
    {
        var available = services.GetService<IServiceProviderIsService>();
        // Without a catalog, CreateFactory's selection depends only on the type.
        return (
            available,
            Factories.GetValue((object?)available ?? typeof(ActivatorUtilities), static _ => new())
        );
    }

    private static Func<IServiceProvider, object> Compile(
        Type handlerType,
        IServiceProviderIsService? available
    )
    {
        try
        {
            return CompileFactory(handlerType, available);
        }
        catch (InvalidOperationException exception)
        {
            // Discovery also includes handlers that may never run. Preparing a
            // plan must preserve their activation error at Resolve, without
            // constructing a handler or its scoped dependencies during startup.
            var failure = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(exception);
            return _ =>
            {
                failure.Throw();
                return null!;
            };
        }
    }

    private static ConstructorInfo? SelectConstructor(
        Type handlerType,
        IServiceProviderIsService? available
    )
    {
        if (handlerType.IsAbstract)
            throw new InvalidOperationException("Instances of abstract classes cannot be created.");

        ConstructorInfo? selected = null;
        var bestLength = -1;
        var multiple = false;
        var seenPreferred = false;
        if (available is not null)
            foreach (var constructor in handlerType.GetConstructors())
            {
                var parameters = constructor.GetParameters();
                var length = parameters.Length;
                foreach (var parameter in parameters)
                    if (!IsService(available, parameter) && !parameter.HasDefaultValue)
                    {
                        length = -1;
                        break;
                    }

                var preferred = constructor.IsDefined(
                    typeof(ActivatorUtilitiesConstructorAttribute),
                    false
                );
                if (preferred)
                {
                    if (seenPreferred)
                        throw new InvalidOperationException(
                            "Multiple constructors were marked with ActivatorUtilitiesConstructorAttribute."
                        );
                    if (length < 0)
                        throw new InvalidOperationException(
                            "Constructor marked with ActivatorUtilitiesConstructorAttribute does not accept all given argument types."
                        );
                }

                // Preserve the pinned DI 8 constructor-selection semantics,
                // including equal-length ambiguity and preferred constructors.
                if (preferred || length > bestLength)
                {
                    selected = constructor;
                    bestLength = length;
                    multiple = false;
                }
                else if (length == bestLength)
                    multiple = true;
                seenPreferred |= preferred;
            }

        if (bestLength < 0)
        {
            if (available is not null)
                throw new InvalidOperationException(
                    $"No constructor for type '{handlerType}' has all required dependencies registered."
                );
            return null;
        }
        if (multiple)
            throw new InvalidOperationException(
                $"Multiple constructors for type '{handlerType}' were found with length {bestLength}."
            );

        return selected;
    }

    private static Func<IServiceProvider, object> CompileFactory(
        Type handlerType,
        IServiceProviderIsService? available
    )
    {
        var selected = SelectConstructor(handlerType, available);
        if (selected is null)
        {
            var factory = ActivatorUtilities.CreateFactory(handlerType, Type.EmptyTypes);
            return provider => factory(provider, null);
        }

        var services = Expression.Parameter(typeof(IServiceProvider), "services");
        var arguments = selected!
            .GetParameters()
            .Select(parameter =>
            {
                var key = parameter.GetCustomAttribute<FromKeyedServicesAttribute>()?.Key;
                Expression resolve = key is null
                    ? Expression.Call(
                        services,
                        nameof(IServiceProvider.GetService),
                        Type.EmptyTypes,
                        Expression.Constant(parameter.ParameterType, typeof(Type))
                    )
                    : Expression.Call(
                        typeof(ZLinkScopedHandlerInstanceOwner),
                        nameof(GetKeyedService),
                        Type.EmptyTypes,
                        services,
                        Expression.Constant(parameter.ParameterType, typeof(Type)),
                        Expression.Constant(key, typeof(object))
                    );
                Expression missing = parameter.HasDefaultValue
                    ? Expression.Convert(
                        parameter.DefaultValue is null
                            ? Expression.Default(parameter.ParameterType)
                            : Expression.Convert(
                                Expression.Constant(parameter.DefaultValue),
                                parameter.ParameterType
                            ),
                        typeof(object)
                    )
                    : Expression.Throw(
                        Expression.New(
                            typeof(InvalidOperationException).GetConstructor([typeof(string)])!,
                            Expression.Constant(
                                $"Unable to resolve service for type '{parameter.ParameterType}' while attempting to activate '{handlerType}'."
                            )
                        ),
                        typeof(object)
                    );
                return Expression.Convert(
                    Expression.Coalesce(resolve, missing),
                    parameter.ParameterType
                );
            });
        return Expression
            .Lambda<Func<IServiceProvider, object>>(Expression.New(selected, arguments), services)
            .Compile();
    }

    private static bool IsService(IServiceProviderIsService available, ParameterInfo parameter)
    {
        var key = parameter.GetCustomAttribute<FromKeyedServicesAttribute>()?.Key;
        if (key is null)
            return available.IsService(parameter.ParameterType);
        if (available is IServiceProviderIsKeyedService keyed)
            return keyed.IsKeyedService(parameter.ParameterType, key);
        throw new InvalidOperationException(
            "This service provider doesn't support keyed services."
        );
    }

    private static object? GetKeyedService(IServiceProvider services, Type type, object key) =>
        services is IKeyedServiceProvider keyed
            ? keyed.GetKeyedService(type, key)
            : throw new InvalidOperationException(
                "This service provider doesn't support keyed services."
            );

    // Disposal releases the owned instances in reverse creation order. Callers
    // that arrive while a release runs share it. An instance whose disposal
    // failed stays owned, and the next DisposeAsync call releases only those,
    // so a failed release is never the terminal result (spec
    // 06-spot-address-messaging §7 step 3 resume).
    public ValueTask DisposeAsync()
    {
        var result = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!_disposed)
                {
                    _disposed = true;
                    foreach (var instance in _fallbackInstances)
                        if (instance.Value is IDisposable or IAsyncDisposable)
                            _undisposed.Add(instance.Value);
                    _undisposed.Reverse();
                    _fallbackInstances.Clear();
                }
                if (_disposeTask is { IsCompleted: false } || _undisposed.Count == 0)
                    return (
                        Task: _disposeTask ?? Task.CompletedTask,
                        Completion: (TaskCompletionSource?)null,
                        Instances: (object[]?)null
                    );
                var instances = _undisposed.ToArray();
                _undisposed.Clear();
                var completion = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _disposeTask = completion.Task;
                return (Task: _disposeTask, Completion: completion, Instances: instances);
            })
        );
        if (result.Completion is not null)
            StartDisposeCore(result.Completion, result.Instances!);
        return new ValueTask(result.Task);
    }

    private void StartDisposeCore(TaskCompletionSource completion, object[] instances)
    {
        if (ExecutionContext.IsFlowSuppressed())
        {
            _ = DisposeCoreAsync(completion, instances);
            return;
        }

        using (ExecutionContext.SuppressFlow())
            _ = DisposeCoreAsync(completion, instances);
    }

    private async Task DisposeCoreAsync(TaskCompletionSource completion, object[] instances)
    {
        List<Exception>? failures = null;
        List<object>? failed = null;
        foreach (var instance in instances)
            try
            {
                if (instance is IAsyncDisposable asyncDisposable)
                    await asyncDisposable.DisposeAsync().ConfigureAwait(false);
                else if (instance is IDisposable disposable)
                    disposable.Dispose();
            }
            catch (Exception exception)
            {
                (failed ??= []).Add(instance);
                (failures ??= []).Add(exception);
            }

        // Failed instances stay owned before the result is visible, so the
        // next caller retries them.
        if (failed is not null)
            AwaitStateLane(_lane.RunAsync(() => _undisposed.AddRange(failed)));
        if (failures is null)
            completion.TrySetResult();
        else if (failures is [var failure] && failure is OperationCanceledException canceled)
            completion.TrySetCanceled(canceled.CancellationToken);
        else if (failures is [var single])
            completion.TrySetException(single);
        else
            completion.TrySetException(new AggregateException(failures));
    }
}
