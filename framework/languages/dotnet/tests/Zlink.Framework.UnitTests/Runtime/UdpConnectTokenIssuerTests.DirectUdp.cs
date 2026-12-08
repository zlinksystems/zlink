using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Xunit.Abstractions;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed partial class UdpConnectTokenIssuerTests(ITestOutputHelper output)
{
    private static readonly TimeSpan ProcessTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    [Trait("native", "true")]
    [Trait("native-server", "true")]
    public async Task direct_udp_single_client_accepts_dotnet_token_once_and_rejects_reuse()
    {
        await RunWithServer(
            "zlink-udp-issuer-",
            async scenario =>
            {
                var token = IssueWith(Key, Protocol, Client, $"127.0.0.1:{scenario.Port}");
                var tokenPath = Path.Combine(scenario.Directory.FullName, "connect.token");
                await File.WriteAllBytesAsync(tokenPath, token);

                await RunProbe(
                    scenario.ProbePath,
                    scenario.Port,
                    tokenPath,
                    expectConnection: true
                );
                await WaitForServerLog(
                    scenario.Server,
                    scenario.LogPath,
                    "server disconnected client "
                );
                await RunProbe(
                    scenario.ProbePath,
                    scenario.Port,
                    tokenPath,
                    expectConnection: false
                );
                var log = await WaitForServerLog(
                    scenario.Server,
                    scenario.LogPath,
                    "connect token has already been used"
                );
                var accepted = Assert.Single(
                    log.Split('\n'),
                    line => line.StartsWith("server accepted client ", StringComparison.Ordinal)
                );
                Assert.Contains($" {Client:x16} in slot ", accepted, StringComparison.Ordinal);
            }
        );
    }

    [Fact]
    [Trait("native", "true")]
    [Trait("native-server", "true")]
    public Task direct_udp_rejects_dotnet_token_signed_with_wrong_key()
    {
        var wrongKey = new byte[32];
        Array.Fill(wrongKey, (byte)0xA5);
        return AssertRejectedToken(
            "wrong-key",
            "connect token failed to decrypt",
            wrongKey,
            Protocol,
            Spot
        );
    }

    [Fact]
    [Trait("native", "true")]
    [Trait("native-server", "true")]
    public Task direct_udp_rejects_dotnet_token_for_another_server_address() =>
        AssertRejectedToken(
            "wrong-address",
            "server address not in connect token whitelist",
            Key,
            Protocol,
            $"127.0.0.1:{FindLoopbackPort()}"
        );

    [Fact]
    [Trait("native", "true")]
    [Trait("native-server", "true")]
    public Task direct_udp_rejects_dotnet_token_with_wrong_protocol_id() =>
        AssertRejectedToken(
            "wrong-protocol",
            "wrong protocol id",
            Key,
            Protocol ^ 1,
            Spot,
            probeProtocol: Protocol ^ 1
        );

    private async Task AssertRejectedToken(
        string scenario,
        string rejection,
        byte[] tokenKey,
        ulong tokenProtocol,
        string tokenSpot,
        ulong? probeProtocol = null
    )
    {
        await RunWithServer(
            $"zlink-udp-{scenario}-",
            async serverScenario =>
            {
                // Prove this server accepts a fresh token before checking its rejection path.
                var validToken = IssueWith(
                    Key,
                    Protocol,
                    Client,
                    $"127.0.0.1:{serverScenario.Port}"
                );
                var validPath = Path.Combine(serverScenario.Directory.FullName, "valid.token");
                await File.WriteAllBytesAsync(validPath, validToken);
                await RunProbe(
                    serverScenario.ProbePath,
                    serverScenario.Port,
                    validPath,
                    expectConnection: true
                );
                await WaitForServerLog(
                    serverScenario.Server,
                    serverScenario.LogPath,
                    "server disconnected client "
                );

                var rejectedSpot =
                    scenario == "wrong-address" ? tokenSpot : $"127.0.0.1:{serverScenario.Port}";
                var rejectedToken = IssueWith(tokenKey, tokenProtocol, Client + 1, rejectedSpot);
                var rejectedPath = Path.Combine(
                    serverScenario.Directory.FullName,
                    "rejected.token"
                );
                await File.WriteAllBytesAsync(rejectedPath, rejectedToken);
                string log;
                if (scenario == "wrong-address")
                {
                    var capturePath = Path.Combine(
                        serverScenario.Directory.FullName,
                        "request.bin"
                    );
                    await RunAddressMismatchProbe(
                        serverScenario.ProbePath,
                        serverScenario.Port,
                        rejectedPath,
                        capturePath
                    );
                    var request = await File.ReadAllBytesAsync(capturePath);
                    using var sender = new UdpClient(AddressFamily.InterNetwork);
                    await sender.SendAsync(
                        request,
                        new IPEndPoint(
                            IPAddress.Loopback,
                            int.Parse(serverScenario.Port, CultureInfo.InvariantCulture)
                        )
                    );
                    log = await WaitForServerLog(
                        serverScenario.Server,
                        serverScenario.LogPath,
                        rejection
                    );
                }
                else
                {
                    await RunProbe(
                        serverScenario.ProbePath,
                        serverScenario.Port,
                        rejectedPath,
                        expectConnection: false,
                        protocol: probeProtocol ?? Protocol,
                        client: Client + 1
                    );
                    log = await WaitForServerLog(
                        serverScenario.Server,
                        serverScenario.LogPath,
                        rejection
                    );
                }
                Assert.Equal(
                    1,
                    log.Split('\n')
                        .Count(line =>
                            line.StartsWith("server accepted client ", StringComparison.Ordinal)
                        )
                );
                // The probe retries, so the server may log the rejection several times; one line is enough.
                var reason = log.Split('\n')
                    .FirstOrDefault(line => line.Contains(rejection, StringComparison.Ordinal));
                Assert.NotNull(reason);
                output.WriteLine($"{scenario} server rejection: {reason}");
            }
        );
    }

    private async Task RunWithServer(string directoryPrefix, Func<ServerScenario, Task> run)
    {
        _ = NativeReader.Value;
        var nativeDirectory = NativeIssuerTestLibrary.RequiredDirectory();
        var serverPath = Path.GetFullPath(Path.Combine(nativeDirectory, "zlink_udp_server"));
        var probePath = Path.GetFullPath(Path.Combine(nativeDirectory, "udp_auth_probe"));
        Assert.True(File.Exists(serverPath), $"Native UDP server is required at {serverPath}.");
        Assert.True(File.Exists(probePath), $"Native UDP auth probe is required at {probePath}.");

        var port = FindLoopbackPort();
        var directory = Directory.CreateTempSubdirectory(directoryPrefix);
        var logPath = Path.Combine(directory.FullName, "server.log");
        File.WriteAllText(logPath, string.Empty);
        var start = new ProcessStartInfo("/bin/bash")
        {
            UseShellExecute = false,
            ArgumentList =
            {
                "-c",
                "exec stdbuf -oL \"$@\" >> \"$0\" 2>&1",
                logPath,
                serverPath,
                port,
                $"0x{Protocol:x}",
                Convert.ToHexString(Key),
                "--bind-host",
                "127.0.0.1",
            },
        };
        start.Environment["ZLINK_UDP_AUTH_TRACE"] = "1";
        using var server =
            Process.Start(start)
            ?? throw new InvalidOperationException("Could not start the UDP server.");
        try
        {
            await WaitForServerLog(server, logPath, $"SERVER_OBJECT port={port} ");
            await run(new ServerScenario(server, probePath, port, directory, logPath));
        }
        finally
        {
            StopProcess(server);
            if (File.Exists(logPath))
                output.WriteLine(File.ReadAllText(logPath));
            directory.Delete(recursive: true);
        }
    }

    private sealed record ServerScenario(
        Process Server,
        string ProbePath,
        string Port,
        DirectoryInfo Directory,
        string LogPath
    );

    private static byte[] IssueWith(byte[] key, ulong protocol, ulong client, string spot) =>
        ZLinkUdpConnectTokenIssuer.Issue(
            new ZLinkUdpConnectTokenKeys(key),
            protocol,
            client,
            spot,
            [],
            Lifetime,
            new TestClock(IssuedAt)
        );

    private async Task RunAddressMismatchProbe(
        string probePath,
        string serverPort,
        string tokenPath,
        string capturePath
    )
    {
        var start = new ProcessStartInfo(probePath)
        {
            UseShellExecute = false,
            ArgumentList =
            {
                "127.0.0.1",
                serverPort,
                $"0x{Protocol:x}",
                $"0x{Client + 1:x}",
                tokenPath,
                "0",
                "1500",
            },
        };
        start.Environment["ZLINK_UDP_CAPTURE_REQUEST"] = capturePath;
        start.Environment["ZLINK_UDP_DROP_PACKETS"] = "1";
        using var probe =
            Process.Start(start)
            ?? throw new InvalidOperationException("Could not start the UDP auth probe.");
        using var timeout = new CancellationTokenSource(ProcessTimeout);
        try
        {
            while (!File.Exists(capturePath))
            {
                Assert.False(
                    probe.HasExited,
                    "UDP auth probe exited before capturing its connection request."
                );
                await Task.Delay(25, timeout.Token);
            }
            output.WriteLine(
                "Captured the token-directed connection request for delivery to the other server address."
            );
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
            throw new TimeoutException(
                "UDP auth probe did not capture a connection request within 10 seconds."
            );
        }
        finally
        {
            StopProcess(probe);
        }
    }

    private static async Task<string> WaitForServerLog(Process server, string path, string marker)
    {
        using var timeout = new CancellationTokenSource(ProcessTimeout);
        try
        {
            while (true)
            {
                Assert.False(server.HasExited, $"UDP server exited while waiting for '{marker}'.");
                var log = await File.ReadAllTextAsync(path, timeout.Token);
                if (log.Contains(marker, StringComparison.Ordinal))
                    return log;
                await Task.Delay(25, timeout.Token);
            }
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
            return await File.ReadAllTextAsync(path);
        }
    }

    private async Task RunProbe(
        string probePath,
        string port,
        string tokenPath,
        bool expectConnection,
        ulong protocol = Protocol,
        ulong client = Client
    )
    {
        var start = new ProcessStartInfo(probePath)
        {
            UseShellExecute = false,
            ArgumentList =
            {
                "127.0.0.1",
                port,
                $"0x{protocol:x}",
                $"0x{client:x}",
                tokenPath,
                expectConnection ? "1" : "0",
                "1500",
            },
        };
        using var probe =
            Process.Start(start)
            ?? throw new InvalidOperationException("Could not start the UDP auth probe.");
        using var timeout = new CancellationTokenSource(ProcessTimeout);
        try
        {
            await probe.WaitForExitAsync(timeout.Token);
            output.WriteLine(
                $"udp_auth_probe expectConnection={expectConnection} exit={probe.ExitCode}"
            );
            Assert.True(
                probe.ExitCode == 0,
                $"UDP auth probe exited with code {probe.ExitCode} (expectConnection={expectConnection})."
            );
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"UDP auth probe timed out (expectConnection={expectConnection})."
            );
        }
        finally
        {
            StopProcess(probe);
        }
    }

    // Called from finally blocks: never throw here, so the original test failure stays visible.
    private static void StopProcess(Process process)
    {
        try
        {
            if (!process.HasExited)
            {
                process.Kill();
            }
        }
        catch (InvalidOperationException)
        {
            // The process exited between the check and Kill.
        }

        if (!process.WaitForExit((int)ProcessTimeout.TotalMilliseconds))
        {
            Console.Error.WriteLine(
                $"UDP test process {process.Id} did not exit within {ProcessTimeout.TotalSeconds} seconds."
            );
        }
    }

    private static string FindLoopbackPort()
    {
        using var socket = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        return ((IPEndPoint)socket.Client.LocalEndPoint!).Port.ToString(
            CultureInfo.InvariantCulture
        );
    }
}
