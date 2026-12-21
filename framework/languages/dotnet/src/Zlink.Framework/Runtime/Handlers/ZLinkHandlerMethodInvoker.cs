using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Reflection;

namespace Zlink.Framework.Runtime.Handlers;

internal delegate ValueTask<object?> ZLinkHandlerMethodInvoker(
    object target,
    object? arg0,
    object? arg1,
    object? arg2,
    object? arg3,
    object? arg4
);

internal delegate ValueTask<object?> ZLinkHandlerDirectInvoker(
    object target,
    object? message,
    IZLinkMessageContext context,
    CancellationToken cancellationToken
);

internal static class ZLinkHandlerMethodInvokerFactory
{
    private readonly record struct DirectCacheKey(MethodInfo Method, int PlanKey, int Count);

    private static readonly ConcurrentDictionary<MethodInfo, ZLinkHandlerMethodInvoker> Cache =
        new();
    private static readonly ConcurrentDictionary<
        DirectCacheKey,
        ZLinkHandlerDirectInvoker
    > DirectCache = new();

    public static ZLinkHandlerMethodInvoker Create(MethodInfo method)
    {
        ArgumentNullException.ThrowIfNull(method);
        return Cache.GetOrAdd(method, Compile);
    }

    public static ZLinkHandlerDirectInvoker CreateDirect(
        MethodInfo method,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan
    )
    {
        ArgumentNullException.ThrowIfNull(method);
        ArgumentNullException.ThrowIfNull(argumentPlan);
        var planKey = PackPlan(argumentPlan);
        var key = new DirectCacheKey(method, planKey, argumentPlan.Count);
        if (DirectCache.TryGetValue(key, out var cached))
            return cached;

        var compiled = CompileDirect(method, argumentPlan);
        return DirectCache.GetOrAdd(key, compiled);
    }

    private static int PackPlan(IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan)
    {
        var key = 0;
        var limit = Math.Min(argumentPlan.Count, 5);
        for (var i = 0; i < limit; i++)
            key |= ((int)argumentPlan[i] & 0x3) << (i * 2);
        return key;
    }

    private static ParameterInfo[] ValidateMethod(MethodInfo method)
    {
        if (method.ContainsGenericParameters)
            throw new ZLinkConfigurationException(
                $"Handler method '{method.DeclaringType?.FullName}.{method.Name}' must not contain open generic parameters."
            );

        var parameters = method.GetParameters();
        foreach (var parameter in parameters)
            if (parameter.ParameterType.IsByRef)
                throw new ZLinkConfigurationException(
                    $"Handler method '{method.DeclaringType?.FullName}.{method.Name}' must not use ref, in, or out parameters."
                );

        return parameters;
    }

    private static ZLinkHandlerMethodInvoker Compile(MethodInfo method)
    {
        var parameters = ValidateMethod(method);

        var target = Expression.Parameter(typeof(object), "target");
        var arg0 = Expression.Parameter(typeof(object), "arg0");
        var arg1 = Expression.Parameter(typeof(object), "arg1");
        var arg2 = Expression.Parameter(typeof(object), "arg2");
        var arg3 = Expression.Parameter(typeof(object), "arg3");
        var arg4 = Expression.Parameter(typeof(object), "arg4");
        var argumentExpressions = new[] { arg0, arg1, arg2, arg3, arg4 };

        var convertedArguments = new Expression[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
        {
            if (i >= argumentExpressions.Length)
                throw new ZLinkConfigurationException(
                    $"Handler method '{method.DeclaringType?.FullName}.{method.Name}' has too many parameters."
                );
            var argument = argumentExpressions[i];
            convertedArguments[i] = Expression.Convert(argument, parameters[i].ParameterType);
        }

        var instance = method.IsStatic ? null : Expression.Convert(target, method.DeclaringType!);
        var call = Expression.Call(instance, method, convertedArguments);

        var body = ZLinkHandlerResultAwaiter.Prepare(call);
        return Expression
            .Lambda<ZLinkHandlerMethodInvoker>(body, target, arg0, arg1, arg2, arg3, arg4)
            .Compile();
    }

    private static ZLinkHandlerDirectInvoker CompileDirect(
        MethodInfo method,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan
    )
    {
        var parameters = ValidateMethod(method);
        if (parameters.Length > 5)
            throw new ZLinkConfigurationException(
                $"Handler method '{method.DeclaringType?.FullName}.{method.Name}' has too many parameters."
            );

        var target = Expression.Parameter(typeof(object), "target");
        var message = Expression.Parameter(typeof(object), "message");
        var context = Expression.Parameter(typeof(IZLinkMessageContext), "context");
        var cancellationToken = Expression.Parameter(
            typeof(CancellationToken),
            "cancellationToken"
        );

        var convertedArguments = new Expression[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
        {
            var parameterType = parameters[i].ParameterType;
            var kind = i < argumentPlan.Count ? argumentPlan[i] : ZLinkHandlerArgumentKind.Default;
            convertedArguments[i] = kind switch
            {
                ZLinkHandlerArgumentKind.Message => Expression.Convert(message, parameterType),
                ZLinkHandlerArgumentKind.Context => Expression.Convert(context, parameterType),
                ZLinkHandlerArgumentKind.CancellationToken => parameterType
                == typeof(CancellationToken)
                    ? cancellationToken
                    : Expression.Convert(cancellationToken, parameterType),
                _ => Expression.Default(parameterType),
            };
        }

        var instance = method.IsStatic ? null : Expression.Convert(target, method.DeclaringType!);
        var call = Expression.Call(instance, method, convertedArguments);

        var body = ZLinkHandlerResultAwaiter.Prepare(call);
        return Expression
            .Lambda<ZLinkHandlerDirectInvoker>(body, target, message, context, cancellationToken)
            .Compile();
    }
}
