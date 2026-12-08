// SPDX-License-Identifier: MPL-2.0
using System;
using System.Diagnostics;
using System.IO;
using UnityEngine;
using Zlink.Udp;

/// Device test driver. Config: <persistentDataPath>/config.txt (key=value lines):
///   protocol=0x7a11  clientbase=5000  quit_after=<sec, 0=never>  reconnect=1  stat_interval=10  unreliable_hz=<Hz>
/// Tokens: <persistentDataPath>/tokens.bin = N*2048 bytes, token i uses clientId clientbase+i.
/// Next token index persists in tokidx.txt, so every connect (also across app restarts) uses a fresh token.
/// All log lines start with "ZLINK-UDP".
public class UdpDeviceTest : MonoBehaviour
{
    ulong protocol = 0x7a11; ulong clientBase = 5000; double quitAfter = 0; bool reconnect = true;
    double statInterval = 10; int unreliableHz;
    double reliableInterval; int maxUnreliableBurst, unreliableChannel, reliableChannel;
    int unreliablePayloadBytes, reliablePayloadBytes;
    Client client; bool connected; double nextConnectAt; bool wantConnect = true;
    readonly Stopwatch clock = Stopwatch.StartNew();
    double nextUnrel, nextRel, nextStat; uint seqU, seqR; int tokenUsed = -1;
    long tx0, tx1, rx0, rx1, connects, disconnects; double connectedAt;
    readonly UdpEvent[] evs = new UdpEvent[32];
    bool quitting;

    static void Log(string s) { UnityEngine.Debug.Log("ZLINK-UDP " + s); }
    string Path(string n) { return System.IO.Path.Combine(Application.persistentDataPath, n); }
    double Now() { return clock.Elapsed.TotalSeconds; }

    void Start()
    {
        var scenario = Resources.Load<TextAsset>("udp_scenario");
        if (scenario == null) throw new InvalidOperationException("udp_scenario.txt is missing");
        foreach (var line in scenario.text.Split('\n'))
        {
            var kv = line.Trim().Split('='); if (kv.Length != 2) continue;
            switch (kv[0])
            {
                case "unreliable_hz": unreliableHz = int.Parse(kv[1]); break;
                case "reliable_interval_seconds": reliableInterval = double.Parse(kv[1]); break;
                case "max_unreliable_burst": maxUnreliableBurst = int.Parse(kv[1]); break;
                case "unreliable_channel": unreliableChannel = int.Parse(kv[1]); break;
                case "reliable_channel": reliableChannel = int.Parse(kv[1]); break;
                case "unreliable_payload_bytes": unreliablePayloadBytes = int.Parse(kv[1]); break;
                case "reliable_payload_bytes": reliablePayloadBytes = int.Parse(kv[1]); break;
            }
        }
        if (unreliableHz <= 0 || reliableInterval <= 0 || maxUnreliableBurst <= 0
            || reliableChannel != 0 || unreliableChannel < 0 || unreliableChannel > byte.MaxValue
            || unreliablePayloadBytes < 4 || unreliablePayloadBytes > 48
            || reliablePayloadBytes < 4 || reliablePayloadBytes > 48)
            throw new InvalidOperationException("udp_scenario.txt has an out-of-range value");
        Application.targetFrameRate = 60;
        Screen.sleepTimeout = SleepTimeout.NeverSleep; // keep the screen on, else Android pauses the app at the system screen timeout
        try
        {
            if (File.Exists(Path("config.txt")))
                foreach (var line in File.ReadAllLines(Path("config.txt")))
                {
                    var kv = line.Split('='); if (kv.Length != 2) continue;
                    string k = kv[0].Trim(), v = kv[1].Trim();
                    if (k == "protocol") protocol = Convert.ToUInt64(v.StartsWith("0x") ? v.Substring(2) : v, v.StartsWith("0x") ? 16 : 10);
                    else if (k == "clientbase") clientBase = ulong.Parse(v);
                    else if (k == "quit_after") quitAfter = double.Parse(v);
                    else if (k == "reconnect") reconnect = v == "1";
                    else if (k == "stat_interval") statInterval = double.Parse(v);
                    else if (k == "unreliable_hz") unreliableHz = int.Parse(v);
                }
        }
        catch (Exception e) { Log("config error " + e.Message); }
        Log("start platform=" + Application.platform + " path=" + Application.persistentDataPath + " quit_after=" + quitAfter + " hz=" + unreliableHz);
        nextStat = Now() + statInterval;
    }

    byte[] NextToken()
    {
        int idx = 0;
        try { if (File.Exists(Path("tokidx.txt"))) idx = int.Parse(File.ReadAllText(Path("tokidx.txt")).Trim()); } catch { }
        byte[] all = File.ReadAllBytes(Path("tokens.bin"));
        if ((idx + 1) * Native.TokenBytes > all.Length) { Log("tokens exhausted idx=" + idx); return null; }
        byte[] tok = new byte[Native.TokenBytes]; Array.Copy(all, idx * Native.TokenBytes, tok, 0, Native.TokenBytes);
        File.WriteAllText(Path("tokidx.txt"), (idx + 1).ToString());
        tokenUsed = idx; return tok;
    }

    void StartConnect()
    {
        byte[] tok = NextToken(); if (tok == null) { wantConnect = false; return; }
        try { client = new Client(protocol, clientBase + (ulong)tokenUsed); }
        catch (Exception e) { Log("create failed: " + e.Message); client = null; wantConnect = true; nextConnectAt = Now() + 2.0; return; }
        int rc = client.Connect(tok);
        Log("connect token=" + tokenUsed + " clientId=" + (clientBase + (ulong)tokenUsed) + " rc=" + rc);
        wantConnect = false; connected = false;
    }

    void DropClient(string why)
    {
        if (client != null) { Log("destroy begin (" + why + ")"); client.Dispose(); client = null; Log("destroy done"); }
        connected = false;
    }

    void Update()
    {
        double now = Now();
        if (quitAfter > 0 && !quitting && now >= quitAfter) { quitting = true; Log("quit requested after " + now.ToString("F1") + "s"); Application.Quit(); return; }
        if (wantConnect && now >= nextConnectAt) StartConnect();
        if (client == null) return;
        int rc = client.Update();
        if (rc != 0) Log("update rc=" + rc);
        int n = client.Poll(evs);
        for (int i = 0; i < n; i++)
        {
            var e = evs[i];
            if (e.Type == EventType.Connected) { connected = true; connects++; connectedAt = now; nextUnrel = now; nextRel = now; Log("CONNECTED token=" + tokenUsed + " t=" + now.ToString("F2")); }
            else if (e.Type == EventType.Disconnected)
            {
                disconnects++; Log("DISCONNECTED reason=" + e.Reason + " (" + Client.ReasonString(e.Reason) + ") connected_for=" + (now - connectedAt).ToString("F1") + "s");
                DropClient("disconnected");
                if (reconnect) { wantConnect = true; nextConnectAt = now + 1.0; }
                return;
            }
            else if (e.Type == EventType.Message)
            {
                if (!e.Unreliable) { rx0++; if (rx0 <= 5 || rx0 % 60 == 0) Log("MESSAGE ch=0 len=" + e.Len + " n=" + rx0); }
                else { rx1++; if (rx1 <= 3) Log("MESSAGE ch=1 len=" + e.Len + " n=" + rx1); }
            }
        }
        if (connected && client != null)
        {
            double step = 1.0 / unreliableHz; int guard = 0;
            while (now >= nextUnrel && guard++ < maxUnreliableBurst) { nextUnrel += step; if (client.SendUnreliable((byte)unreliableChannel, MakePayload(seqU++, unreliablePayloadBytes)) == 0) tx1++; }
            if (now >= nextUnrel + 1) nextUnrel = now;
            if (now >= nextRel) { nextRel += reliableInterval; if (nextRel < now) nextRel = now + reliableInterval; if (client.Send(reliableChannel, MakePayload(seqR++, reliablePayloadBytes)) == 0) tx0++; }
        }
        if (now >= nextStat)
        {
            nextStat += statInterval;
            Log("STAT t=" + now.ToString("F0") + " connected=" + connected + " tx0=" + tx0 + " tx1=" + tx1 + " rx0=" + rx0 + " rx1=" + rx1 + " connects=" + connects + " disconnects=" + disconnects +
                " monoMB=" + (GC.GetTotalMemory(false) / 1048576.0).ToString("F1"));
        }
    }

    byte[] MakePayload(uint seq, int len)
    {
        var b = new byte[len]; b[0] = (byte)seq; b[1] = (byte)(seq >> 8); b[2] = (byte)(seq >> 16); b[3] = (byte)(seq >> 24);
        for (int i = 4; i < len; i++) b[i] = (byte)(seq + i); return b;
    }

    void OnApplicationPause(bool paused) { Log("PAUSE " + paused + " t=" + Now().ToString("F1") + " connected=" + connected); }
    void OnApplicationFocus(bool focus) { Log("FOCUS " + focus + " t=" + Now().ToString("F1")); }
    void OnApplicationQuit()
    {
        Log("OnApplicationQuit connected=" + connected + " tx0=" + tx0 + " tx1=" + tx1 + " rx0=" + rx0 + " rx1=" + rx1);
        DropClient("quit"); Log("quit cleanup done");
    }
}
