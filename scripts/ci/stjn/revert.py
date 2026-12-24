# revert.py <name>: takes one place of the change back. Runs from the repository root.
import sys
N = "framework/languages/node/packages/framework/src/runtime/"
D = "framework/languages/dotnet/src/Zlink.Framework/Runtime/"
L = N + "channels/channel-runtime-lifecycle.ts"
R = {
    # Node: the deadline does not reach one kind of receive loop.
    "node-channel": (L, "work.channelLoops.map((loop) => loop.stop(signal))", "work.channelLoops.map((loop) => loop.stop())"),
    "node-route": (L, "work.routeLoops.map((loop) => loop.stop(signal))", "work.routeLoops.map((loop) => loop.stop())"),
    "node-subscriber": (L, "work.subscriberLoops.map((loop) => loop.stop(signal))", "work.subscriberLoops.map((loop) => loop.stop())"),
    "node-manual": (L, "active.loop.stop(signal)", "active.loop.stop(signal && undefined)"),
    "node-transition": (L, "awaitWithAbort(state.transition, signal).then(close, close)", "awaitWithAbort(state.transition, signal && undefined).then(close, close)"),
    "node-automatic": (N + "channels/fanout-location-runtime.ts", "current.stopReceiver(signal)", "current.stopReceiver(signal && undefined)"),
    # Node: OnJoinedActor failure ends the committed Join.
    "join-user": (N + "spots/spot-actor-membership.ts", "        await dispatcher.notifyJoinActor(actor);\n      } catch (error) {\n", "        await dispatcher.notifyJoinActor(actor);\n      } catch (error) {\n        if (Date.now() > 0) throw error;\n"),
    "join-entry": (N + "spots/spot-node-runtime-manager.ts", "return activation.notifyJoinActor(actor, signal, (error) =>", "if (Date.now() > 0) return activation.notifyJoinActor(actor, signal);\n    return activation.notifyJoinActor(actor, signal, (error) =>"),
    "join-report": (N + "spots/spot-actor-membership.ts", "  sinks.closeErrorSink?.reportRuntimeTaskException(`${packetName} ${actorId}`, error);\n  const reporter = sinks.dispatchErrors;", "  const reporter = packetName === 'OnJoinCompleted' ? sinks.dispatchErrors : undefined;"),
    # .NET
    "dn-token": (D + "Backend/DotNet/Wrappers/ZLinkBackendSpotNodeWrapper.cs", "_pump.StopAsync(cancellationToken)", "_pump.StopAsync(CancellationToken.None)"),
    "dn-shared": (D + "Dispatch/ZLinkApplicationSourceStop.cs", "source.Completion.WaitAsync(deadline)", "source.Completion.WaitAsync(CancellationToken.None)"),
    "dn-expire": (D + "Dispatch/ZLinkApplicationSourceStop.cs", "            await expire().ConfigureAwait(false);\n", "            _ = expire;\n"),
    "dn-late": (D + "Dispatch/ZLinkApplicationSourceStop.cs", "            _ = CompleteLateAsync();\n", "            if (Environment.TickCount64 < 0)\n                _ = CompleteLateAsync();\n"),
}
f, a, b = R[sys.argv[1]]
s = open(f, encoding="utf-8", newline="").read().replace("\r\n", "\n")
assert s.count(a) == 1, (sys.argv[1], s.count(a))
open(f, "w", encoding="utf-8", newline="\n").write(s.replace(a, b))
