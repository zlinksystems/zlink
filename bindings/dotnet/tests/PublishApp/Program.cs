using System.Diagnostics;
using System.Runtime.InteropServices;
using Systems.Zlink;

// Sends one request from a DEALER to a ROUTER and prints the native libraries that were loaded.
// With the argument "udp" it also calls the UDP issuer and the UDP client, the way Zlink.Framework
// and Zlink.Stream.Connector find them.
var timeout = TimeSpan.FromSeconds(30);
using (var context = Zlink.CreateContext())
using (var router = context.CreateRouterSocket())
using (var dealer = context.CreateDealerSocket())
{
    router.Options.ReceiveTimeout = timeout;
    router.Bind("tcp://127.0.0.1:*");
    dealer.Connect(router.Options.LastEndpoint);
    using var completions = Zlink.CreatePoller();
    completions.Add(dealer, PollEventFlags.PollCompletion, 0);

    using var request = Message.From("ping");
    var pending = dealer.Request().Message(request).Timeout(timeout).Async().Reply;
    var server = Task.Run(() =>
    {
        using var received = Received.Create();
        router.Recv(received);
        using var answer = Message.From(received.Parts[0].GetString() + " pong");
        router.Reply(received.RoutingId!.Value, received.ReplyToken!).Message(answer).Submit();
    });
    // The poller also resumes a request that was submitted before the connection was ready.
    var clock = Stopwatch.StartNew();
    while (!pending.IsCompleted && clock.Elapsed < timeout)
        completions.Wait(new PollEvent[1], TimeSpan.FromMilliseconds(100));
    await server;
    var reply = await pending.WaitAsync(timeout);
    if (reply[0].GetString() != "ping pong")
        throw new InvalidOperationException($"unexpected reply: {reply[0].GetString()}");
    foreach (var part in reply)
        part.Dispose();
}

if (args.Contains("udp"))
{
    Console.WriteLine($"UDP issuer ABI version: {Native.IssuerAbiVersion()}");
    Console.WriteLine($"UDP client clock: {Native.ClientNow()}");
}

// run_publish_tests.sh checks that these paths belong to the published app.
foreach (var path in Native.LoadedLibraries())
{
    var name = Path.GetFileName(path);
    if (name.StartsWith("zlink", StringComparison.Ordinal) || name.StartsWith("libzlink", StringComparison.Ordinal))
        Console.WriteLine($"loaded: {path}");
}

internal static class Native
{
    [DllImport("zlink_udp_issuer", EntryPoint = "zlink_udp_issuer_abi_version", CallingConvention = CallingConvention.Cdecl)]
    internal static extern uint IssuerAbiVersion();

    // The UDP client has no version function; this one needs no connection either.
    [DllImport("zlink_udp_client", EntryPoint = "zlink_udp_client_now", CallingConvention = CallingConvention.Cdecl)]
    internal static extern double ClientNow();

    [DllImport("/usr/lib/libSystem.dylib")]
    private static extern uint _dyld_image_count();

    [DllImport("/usr/lib/libSystem.dylib")]
    private static extern IntPtr _dyld_get_image_name(uint index);

    internal static IEnumerable<string> LoadedLibraries()
    {
        if (!OperatingSystem.IsMacOS())
        {
            using var process = Process.GetCurrentProcess();
            return process.Modules.Cast<ProcessModule>().Select(module => module.FileName).Distinct().ToArray();
        }

        // On macOS Process.Modules has only the program itself.
        return Enumerable.Range(0, (int)_dyld_image_count())
            .Select(index => Marshal.PtrToStringUTF8(_dyld_get_image_name((uint)index)) ?? "").ToArray();
    }
}
