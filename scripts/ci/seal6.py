"""Temporary instrumentation: applied to a checked-out tree in CI, never committed to a product branch."""
import re
B = "framework/languages/dotnet/"
def sub(path, pairs):
    s = open(B + path, encoding="utf-8", newline="").read().replace("\r\n", "\n")
    for a, b in pairs:
        assert s.count(a) == 1, (path, a, s.count(a))
        s = s.replace(a, b)
    open(B + path, "w", encoding="utf-8", newline="").write(s)
sub("src/Zlink.Framework/Runtime/Diagnostics/ZLinkFrameworkDebugLog.cs", [(
    "        ZLinkMessageFlowDelivery.SubmitStderr(message);",
    '        lock (AbsentValue)\n            System.IO.File.AppendAllText(\n'
    '                Environment.GetEnvironmentVariable("SEAL6_LOG")!,\n'
    '                $"{DateTime.UtcNow:HH:mm:ss.fff} {message}\\n"\n            );')])
sub("tests/Zlink.Framework.UnitTests/Runtime/HostRelocationSealStageTests.HostReady.cs", [
    ("        var result = await RelocateForHostReadyAsync(\n",
     '        Mark($"second-start middle={middle.LocalNodeRid} first={first.LocalNodeRid} next={next.LocalNodeRid} middleSeesFirst={HasHostReadyRoute(middle, first)}");\n'
     "        var result = await RelocateForHostReadyAsync(\n"),
    ("        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);\n",
     '        Mark($"second-end {result} middleSeesNext={HasHostReadyRoute(middle, next)}");\n'
     '        Assert.True(ZLinkFrameworkRelocationOutcome.Relocated == result.Outcome, $"second {result}");\n'),
    ("    private static bool HasHostReadyRoute(",
     '    private static void Mark(string text) =>\n        Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery($"@@{text}");\n\n'
     "    private static bool HasHostReadyRoute("),
])
sub("tests/Zlink.Framework.UnitTests/Runtime/SingleDealerClientTests.cs", [
    ('            var reqTask = route\n                .RequestToChannel("work", new EchoReq("late-admit"))',
     '            double slept = 0, delayed = 0;\n'
     '            var sleeper = new Thread(() =>\n            {\n                Thread.Sleep(400);\n                slept = Stopwatch.GetElapsedTime(started).TotalMilliseconds;\n            });\n'
     '            sleeper.Start();\n'
     '            async Task DelayAsync()\n            {\n                await Task.Delay(400).ConfigureAwait(false);\n                delayed = Stopwatch.GetElapsedTime(started).TotalMilliseconds;\n            }\n'
     '            var delay = DelayAsync();\n'
     '            var reqTask = route\n                .RequestToChannel("work", new EchoReq("late-admit"))'),
    ("            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, ex.Kind);\n            Assert.True(\n                elapsed < TimeSpan.FromMilliseconds(600),",
     '            sleeper.Join();\n            await delay;\n'
     '            System.IO.File.AppendAllText(\n                Environment.GetEnvironmentVariable("SEAL6_DL")!,\n'
     '                $"request={elapsed.TotalMilliseconds:F0} delay={delayed:F0} sleep={slept:F0}\\n"\n            );\n'
     "            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, ex.Kind);\n            Assert.True(\n                elapsed < TimeSpan.FromMilliseconds(600),"),
])
