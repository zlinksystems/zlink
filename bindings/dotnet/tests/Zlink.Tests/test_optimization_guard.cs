using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using Xunit;

namespace Systems.Zlink.Tests;

public sealed class test_optimization_guard
{
    // Match modifier words structurally instead of maintaining a modifier
    // allow-list. This keeps valid forms such as `public unsafe class` and a
    // nested `public new class` visible to the source-boundary gate.
    private static readonly Regex PublicNamedTypeDeclaration = new(
        @"\bpublic\b(?<Modifiers>(?:\s+[A-Za-z_][A-Za-z0-9_]*)*)\s+" +
        @"(?<Kind>class|struct|record|interface|enum)\b" +
        @"(?:\s+(?:class|struct))?\s+(?<Name>[A-Za-z_][A-Za-z0-9_]*)",
        RegexOptions.Compiled);

    private static readonly Regex PublicDelegateDeclaration = new(
        @"\bpublic\b(?<Modifiers>(?:\s+[A-Za-z_][A-Za-z0-9_]*)*)\s+" +
        @"delegate\b[^;{}=]*?\b(?<Name>[A-Za-z_][A-Za-z0-9_]*)" +
        @"\s*(?:<[^;{}()]*>)?\s*\(",
        RegexOptions.Compiled);

    [Fact]
    public void runtime_source_does_not_use_dynamic_interop_workarounds()
    {
        string source = ReadZlinkSource();

        Assert.DoesNotContain("GetMethod(", source, StringComparison.Ordinal);
        Assert.DoesNotContain("GetField(", source, StringComparison.Ordinal);
        Assert.DoesNotContain("BindingFlags.NonPublic", source, StringComparison.Ordinal);
        Assert.DoesNotContain("MethodInfo.Invoke", source, StringComparison.Ordinal);
        Assert.DoesNotContain("FieldInfo.GetValue", source, StringComparison.Ordinal);
    }

    [Fact]
    public void publish_topic_cache_encodes_null_terminated_utf8_without_temp_string()
    {
        string source = ReadZlinkSource();

        Assert.Contains("PublishTopicEncoding.GetNullTerminatedUtf8", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("topic + '\\0'", source,
            StringComparison.Ordinal);
    }

    [Fact]
    public void topic_message_writable_buffer_receive_does_not_reset_topic_twice()
    {
        string source = ReadZlinkSource();

        Assert.Contains("ResetForReuse(false)", source,
            StringComparison.Ordinal);
        Assert.Contains("avoiding a transient empty", source,
            StringComparison.Ordinal);
    }

    [Fact]
    public void request_uses_whole_message_core_api_without_binding_registry()
    {
        string path = Path.Combine(BindingRoot(), "src", "Zlink", "Runtime",
            "Messaging", "CompletionOwner.cs");
        string source = File.ReadAllText(path);

        Assert.Contains("NativeMethods.zlink_request(", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("SelectRouterTarget", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("SendCompletionRegistry", source,
            StringComparison.Ordinal);
    }

    private static readonly System.Text.RegularExpressions.Regex Forbidden = new(
        @"\b(lock|synchronized|Monitor(?=\s*\.)|ReentrantLock|condition|Mutex|SpinWait|SpinLock|" +
        @"Semaphore(Slim)?|ReaderWriterLock(Slim)?|BlockingCollection|Concurrent\w*|ArrayPool|" +
        @"ManualResetEvent(Slim)?|AutoResetEvent|CountdownEvent|Barrier|WaitHandle|EventWaitHandle|" +
        @"WaitAny|WaitAll|SignalAndWait|WaitAsync|WaitOne|Wait|Join|Sleep|Yield|Delay|SpinUntil|SpinOnce|EnterReadLock|EnterWriteLock|Synchronized)\b");

    private static IEnumerable<string> Violations(string source, string file = "")
    {
        var code = System.Text.RegularExpressions.Regex.Replace(source,
            @"//[^\n]*|/\*[\s\S]*?\*/", "");
        var method = "";
        foreach (var line in code.Split('\n').Select(line => line.Trim()))
        {
            if (line.StartsWith("private ") || line.StartsWith("public ") || line.StartsWith("internal "))
                method = line;
            if (!Forbidden.IsMatch(line))
                continue;
            if (file == "Poller.cs" && line == "public int Wait(Span<PollEvent> destination, TimeSpan timeout)")
                continue;
            if (file == "CompletionOwner.cs")
            {
                // The only parked callers wait for their turn or submit result.
                if (line == "signal.WaitOne();" && (method.StartsWith("private void DrainInline(")
                    || method == "private long Join()"))
                    continue;
                if (line is "private long Join()" or "state = Join();" or
                    "internal readonly ManualResetEvent Signal = new(false);" or
                    "private ManualResetEvent? _join;" or
                    "using var signal = new ManualResetEvent(false);")
                    continue;
            }
            yield return line;
        }
    }

    [Theory]
    [InlineData("ArrayPool<byte>.Shared.Rent(9)")]
    [InlineData("new SpinLock()")]
    [InlineData("new SemaphoreSlim(1)")]
    [InlineData("new ManualResetEventSlim()")]
    [InlineData("new ConcurrentBag<int>()")]
    [InlineData("new ConcurrentStack<int>()")]
    [InlineData("new BlockingCollection<int>()")]
    [InlineData("new ReaderWriterLockSlim()")]
    [InlineData("signal.WaitOne();")]
    [InlineData("gate.Wait()")]
    [InlineData("gate.WaitOne()")]
    [InlineData("Monitor.Enter(sync)")]
    public void completion_guard_rejects_blocking_primitives(string statement)
    {
        Assert.Single(Violations("/* ignored */ " + statement));
        Assert.Empty(Violations("Interlocked.Exchange(ref state, 0); // " + statement));
    }

    [Fact]
    public void completion_paths_use_no_mutual_exclusion()
    {
        var root = Path.Combine(BindingRoot(), "src", "Zlink", "Runtime");
        var files = new[] { "Completion*.cs", "Message*.cs", "*Submit*.cs",
            "NativeMessageParts.cs", "MultipartMessageCollection.cs", "OperationMessageBuffer.cs", "RequestReplySupport.cs" }
            .SelectMany(pattern => Directory.GetFiles(Path.Combine(root, "Messaging"), pattern))
            .Concat(new[] { "Eventing/Poller.cs", "Handles/Context.cs", "Sockets/SocketHandle.cs",
                "Sockets/SocketOperations.Send.cs", "Sockets/SocketOperations.Request.cs",
                "Sockets/SocketOperations.Reply.cs", "Sockets/DealerSocket.cs", "Sockets/RouterSocket.cs",
                "Sockets/SocketKernel.cs", "Sockets/SocketKernel.Lifecycle.cs", "Sockets/SocketKernel.Send.cs",
                "Sockets/SocketKernel.SendCore.cs", "Sockets/SocketKernel.MultipartSubmit.cs",
                "Sockets/SocketKernel.ReceiveCore.cs" }.Select(name => Path.Combine(root, name)));
        var poller = File.ReadAllText(Path.Combine(root, "Eventing", "Poller.cs"));
        Assert.DoesNotContain("TryBeginClose(", poller);
        Assert.DoesNotContain("DestroyHandle(", poller);
        var nativeOwner = File.ReadAllText(Path.Combine(root, "Handles", "NativeOwner.cs"));
        Assert.Empty(Violations(nativeOwner.Remove(
            nativeOwner.IndexOf("protected bool TryBeginClose()", StringComparison.Ordinal),
            nativeOwner.IndexOf("protected void EndClose()", StringComparison.Ordinal)
            - nativeOwner.IndexOf("protected bool TryBeginClose()", StringComparison.Ordinal))));
        Assert.Empty(files.SelectMany(path => Violations(File.ReadAllText(path), Path.GetFileName(path))
            .Select(line => $"{Path.GetFileName(path)} {line}")));
    }

    [Fact]
    public void completion_progress_has_no_runtime_background_owner()
    {
        string path = Path.Combine(BindingRoot(), "src", "Zlink", "Runtime",
            "Messaging", "CompletionOwner.cs");
        string source = File.ReadAllText(path);

        Assert.DoesNotContain("new Thread(", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("Thread.Sleep", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("Task.Delay", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("new Timer(", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("PeriodicTimer", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("Task.Yield()", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("Task.Run(", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("RuntimePump", source,
            StringComparison.Ordinal);
        Assert.Contains("EnsurePublicOwner();", source,
            StringComparison.Ordinal);
        Assert.Contains("DrainInline(entry);", source,
            StringComparison.Ordinal);
        Assert.Contains("zlink_completion_recv(_handle.NativeHandle,", source,
            StringComparison.Ordinal);
        Assert.Contains("_handle.TryReserve()", source, StringComparison.Ordinal);
        Assert.Contains("_handle.Release();", source, StringComparison.Ordinal);
    }

    [Fact]
    public void completion_poller_halves_the_registration_range_on_each_comparison()
    {
        string file = Path.Combine(BindingRoot(), "src", "Zlink", "Runtime",
            "Eventing", "Poller.cs");
        string source = ReadSourceForOrderedChecks(file);
        Assert.Contains("FindCompletion(items, nativeEvent.Socket)", source);
        AssertSourceOrder(source, file,
            "private static CompletionOwner? FindCompletion(",
            "while (low <= high)",
            "int middle = low + (high - low) / 2;",
            "low = middle + 1;",
            "high = middle - 1;");
        AssertSourceOrder(source, file,
            "Array.Sort(next,",
            "Interlocked.CompareExchange(ref _items, next, current)");
    }

    [Fact]
    public void async_send_retains_payload_only_after_backpressure()
    {
        string path = Path.Combine(BindingRoot(), "src", "Zlink", "Runtime",
            "Messaging", "CompletionOwner.cs");
        string source = File.ReadAllText(path);

        int firstAttempt = source.IndexOf(
            "var attempt = SubmitSend(target, parts, DontWait,",
            StringComparison.Ordinal);
        int retainedSnapshot = source.IndexOf(
            "retained = RequestReplySupport.CloneParts(parts);",
            StringComparison.Ordinal);

        Assert.True(firstAttempt >= 0);
        Assert.True(retainedSnapshot > firstAttempt);
    }

    [Fact]
    public void async_request_reuses_completed_admission_until_backpressured()
    {
        string file = Path.Combine(BindingRoot(), "src", "Zlink", "Runtime",
            "Messaging", "CompletionOwner.cs");
        string source = ReadSourceForOrderedChecks(file);
        AssertSourceOrder(source, file,
            "internal RequestSubmission RequestAsync(",
            "return new RequestSubmission(SubmitResult.Ok, entry.Admitted, entry.Task);",
            "if (IsWritableWait(attempt))",
            "entry.PrepareAdmissionWait();",
            "entry.Arm(attempt.CompletionId, retained);");
        AssertSourceOrder(source, file,
            "private static readonly TaskCompletionSource CompletedAdmission = CreateCompletedAdmission();",
            "_admitted = cancellation.CanBeCanceled ? new(TaskCreationOptions.RunContinuationsAsynchronously) : CompletedAdmission;",
            "private static TaskCompletionSource CreateCompletedAdmission()",
            "admission.SetResult();",
            "internal void PrepareAdmissionWait()",
            "if (ReferenceEquals(_admitted, CompletedAdmission))",
            "_admitted = new(TaskCreationOptions.RunContinuationsAsynchronously);");
    }

    [Fact]
    public void completion_receive_does_not_marshal_record_size_per_receive()
    {
        string source = File.ReadAllText(Path.Combine(BindingRoot(), "src",
            "Zlink", "Runtime", "Messaging", "CompletionOwner.cs"));

        Assert.Empty(Regex.Matches(source, @"\bMarshal\.SizeOf<ZlinkCompletion>\(\)"));
    }

    [Fact]
    public void completion_reply_and_receive_share_part_adoption()
    {
        string root = Path.Combine(BindingRoot(), "src", "Zlink", "Runtime",
            "Messaging");
        string completion = File.ReadAllText(Path.Combine(root, "CompletionOwner.cs"));
        string vector = File.ReadAllText(Path.Combine(root, "Message.NativeVector.cs"));

        Assert.Single(Regex.Matches(completion + vector, @"\bresult\[i\]\s*=\s*(?:Message\.)?MoveFromNative\("));
    }

    [Fact]
    public void multi_request_perf_uses_one_atomic_lifetime_update_per_request()
    {
        const string file = "PerfMultiSocketReqRep.cs";
        string source = ReadSourceForOrderedChecks(Path.Combine(BindingRoot(), "perf",
            "multi", "Zlink.BindingBench.Multi", "src", file));

        Assert.Single(Regex.Matches(source,
            @"\bInterlocked\.(?:Increment|Decrement)\(ref (?:pendingRequests|submittedRequests|retiredRequests)\)"));
        AssertSourceOrder(source, file,
            "Zlink.MultipartClose(parts);",
            "Interlocked.Increment(ref retiredRequests);",
            "submittedRequests++;",
            "_ = ObserveRequestAsync(slot, submission);",
            "while (Volatile.Read(ref retiredRequests) != submittedRequests)");
    }

    [Fact]
    public void async_request_retains_payload_only_after_backpressure()
    {
        string path = Path.Combine(BindingRoot(), "src", "Zlink", "Runtime",
            "Messaging", "CompletionOwner.cs");
        string source = File.ReadAllText(path);

        int requestPath = source.IndexOf(
            "internal RequestSubmission RequestAsync",
            StringComparison.Ordinal);
        int firstAttempt = source.IndexOf(
            "var attempt = SubmitRequest(target, parts, timeoutMs, DontWait,",
            requestPath, StringComparison.Ordinal);
        int retainedSnapshot = source.IndexOf(
            "retained = RequestReplySupport.CloneParts(parts);",
            firstAttempt, StringComparison.Ordinal);
        int writableRetry = source.IndexOf("internal void Retry()",
            retainedSnapshot, StringComparison.Ordinal);

        Assert.True(requestPath >= 0);
        Assert.True(firstAttempt > requestPath);
        Assert.True(retainedSnapshot > firstAttempt);
        Assert.True(writableRetry > retainedSnapshot);
    }

    [Fact]
    public void shutdown_errno_maps_to_terminated_submit_result()
    {
        Type exceptionType = typeof(ZlinkException);
        Assert.True((bool)CompletionOwnerTestAccess.InvokeStatic(exceptionType,
            "IsTerminationError", CoreTestSupport.Errno("ESHUTDOWN"))!);
        Assert.True((bool)CompletionOwnerTestAccess.InvokeStatic(exceptionType,
            "IsTerminationError", CoreTestSupport.Errno("ETERM"))!);
        Assert.False((bool)CompletionOwnerTestAccess.InvokeStatic(exceptionType,
            "IsTerminationError", CoreTestSupport.Errno("EAGAIN"))!);
    }

    [Fact]
    public void samples_and_perf_use_only_public_binding_contracts()
    {
        string source = ReadSampleAndPerfSource();
        string[] forbidden =
        {
            "Systems.Zlink.Native",
            "Systems.Zlink.Sockets.Internal",
            "Systems.Zlink.Runtime",
            "NativeMethods",
            "NativeLibraryLoader",
            "DllImport(",
            "LibraryImport(",
            "BindingFlags.NonPublic",
            "InternalsVisibleTo",
            "FromNative",
            "MoveFromNative"
        };

        var violations = new List<string>();
        foreach (string token in forbidden)
        {
            if (source.Contains(token, StringComparison.Ordinal))
                violations.Add(token);
        }

        Assert.Empty(violations);
    }

    [Fact]
    public void perf_measurement_helpers_branch_on_submit_result()
    {
        string path = Path.Combine(BindingRoot(), "perf", "common",
            "Zlink.BindingBench.Common", "PerfSocketIo.cs");
        string source = File.ReadAllText(path);

        Assert.Equal(4, Regex.Matches(source,
            @"public static SendSubmission SendMeasurementAsync\(").Count);
        Assert.DoesNotContain("IsCompleted", source,
            StringComparison.Ordinal);
        Assert.Contains("submission.Result == SubmitResult.Backpressured", source,
            StringComparison.Ordinal);
        Assert.Contains("submission.Admitted", source,
            StringComparison.Ordinal);
    }

    [Fact]
    public void routed_multi_clients_use_public_completion_poller_rounds()
    {
        string sourceRoot = Path.Combine(BindingRoot(), "perf", "multi",
            "Zlink.BindingBench.Multi", "src");
        string[] clients =
        {
            "PerfMultiDealerRouterClient.cs",
            "PerfMultiRouterRouterClient.cs"
        };

        foreach (string client in clients)
        {
            string source = ReadSourceForOrderedChecks(Path.Combine(sourceRoot, client));
            // Each socket gets a public completion owner before submission.
            // The send loop and echo drain use that same poller for completion and POLLIN.
            AssertSourceOrder(source, client,
                "Array.Fill(eventMasks, SocketPollIn | PollEventFlags.PollCompletion);",
                "PollSocketEvents(pollManager, sockets, eventMasks, 0);",
                "new MultiSenderRotation(slots.Length)",
                "void RecordAccepted() { long nowTicks = Stopwatch.GetTimestamp();",
                "schedule?.Accepted(EpochNsFromTimestamp(nowTicks));",
                "for (; visited < slots.Length;)",
                "slots[rotation.Index]",
                "if (slot.AdmissionPending) { rotation.Advance(); visited++; continue; }",
                "StartAdmission(slot, replies, RecordAccepted)",
                "rotation.Accepted()",
                "while (Stopwatch.GetTimestamp() < benchDeadlineTicks)",
                "var (submitted, visitedAll) = SubmitDue();",
                "int completionWaitMs = submitted ? 0",
                "PollSocketEvents(pollManager, sockets, eventMasks, completionWaitMs);",
                "for (int i = 0; i < readyCount; i++) HandleClientEvent(pollManager, slots,",
                "await replies.WaitAsync(",
                "timeoutMs => PollSocketEvents(pollManager, sockets, eventMasks, timeoutMs)",
                "for (int i = 0; i < readyCount; i++) HandleClientEvent(pollManager, slots,");
            // Both immediate and deferred admission advance the same schedule.
            AssertSourceOrder(source, client,
                "private static bool StartAdmission(",
                "if (submission.Result == SubmitResult.Ok) { onAccepted();",
                "slot.BeginAdmission();",
                "submission.Admitted, message, replies, slot, onAccepted);",
                "await admission.ConfigureAwait(false); onAccepted();");
            Assert.Single(Regex.Matches(source, @"\bschedule\??\.Accepted\("));
            Assert.Single(Regex.Matches(source, @"\bRecordAccepted\("));
            Assert.Equal(2, Regex.Matches(source, @"\bonAccepted\(").Count);
            Assert.DoesNotMatch(@"\bschedule\??\.Submitted\(", source);
            Assert.DoesNotContain("admissionSignal.", source,
                StringComparison.Ordinal);
            Assert.DoesNotContain("Math.Min(50, remainingMs)", source,
                StringComparison.Ordinal);
            Assert.DoesNotContain("await Task.Yield()", source,
                StringComparison.Ordinal);
            Assert.DoesNotContain("SendLoopAsync", source,
                StringComparison.Ordinal);
            Assert.DoesNotContain("new Task[slots.Length]", source,
                StringComparison.Ordinal);
            Assert.DoesNotContain("WaitingForReply", source,
                StringComparison.Ordinal);
            Assert.DoesNotContain("IsCompleted", source,
                StringComparison.Ordinal);
            Assert.DoesNotContain("TryCompletePendingAdmission", source,
                StringComparison.Ordinal);
        }

        string signal = File.ReadAllText(Path.Combine(sourceRoot,
            "PerfMultiAdmissionSignal.cs"));
        Assert.Contains("poll(Math.Min(50, timeoutMs))", signal,
            StringComparison.Ordinal);
        Assert.DoesNotContain("Task.Delay", signal,
            StringComparison.Ordinal);
    }

    [Fact]
    public void message_vector_adoption_captures_errno_before_dispose()
    {
        string source = File.ReadAllText(Path.Combine(BindingRoot(), "src",
            "Zlink", "Runtime", "Messaging", "Message.NativeVector.cs"));
        Assert.Contains("result[i] = MoveFromNative(ref src[i]);", source,
            StringComparison.Ordinal);
        AssertSourceOrder(source, "Message.NativeVector.cs",
            "var rc = NativeMethods.zlink_msg_adopt(ref result.NativeMsg, ref source);",
            "throw ZlinkException.CreateConfigException((ConfigResult)rc);",
            "result.Dispose();");

        string errors = File.ReadAllText(Path.Combine(BindingRoot(), "src",
            "Zlink", "Runtime", "Errors", "ZlinkException.Native.cs"));
        AssertSourceOrder(errors, "ZlinkException.Native.cs",
            "CreateConfigException(ConfigResult result)",
            "return new ZlinkConfigException(result, NativeMethods.GetLastPInvokeError());");
    }

    [Fact]
    public void remaining_multi_async_senders_register_public_completion_owners()
    {
        string sourceRoot = Path.Combine(BindingRoot(), "perf", "multi",
            "Zlink.BindingBench.Multi", "src");

        const string dealerDealerClient = "PerfMultiDealerDealerClient.cs";
        string dealerDealer = ReadSourceForOrderedChecks(Path.Combine(sourceRoot,
            dealerDealerClient));
        // Register the public completion owner for every active socket before
        // either send window. Drive that owner before consuming pending admissions.
        AssertSourceOrder(dealerDealer, dealerDealerClient,
            "private static bool RunSendPhase(",
            "pollManager.PollSockets(activeClients, PollEventFlags.PollCompletion, 0);",
            "long sent = RunSendWindow(pollManager, activeClients,",
            "RunSendWindow(pollManager, activeClients,",
            "internal static long RunSendWindow(PollManager pollManager, List<ISocket> sockets,",
            "void ProgressAdmissions(",
            "pollManager.PollSockets(sockets, PollEventFlags.PollCompletion, waitMs);",
            "admission.GetAwaiter().GetResult();",
            "SendSubmission submission = PerfSocketIo.SendMeasurementAsync(",
            "ProgressAdmissions(waitMs); nowNs = EpochNs(); }",
            "while (pending > 0) {",
            "ProgressAdmissions(MultiPacedSchedule.MillisecondsUntil(nowNs, drainEndNs), measureWait: false);");

        const string relayFile = "PerfMultiRoutedRelayServer.cs";
        string relay = ReadSourceForOrderedChecks(Path.Combine(sourceRoot, relayFile));
        // Keep completion polling enabled while the relay holds a received envelope.
        AssertSourceOrder(relay, relayFile,
            "if (!reservationFull && pending.Count == 0) return 0;",
            "masks[0] = PollEventFlags.PollCompletion;",
            "if (!reservationFull && drainDeadline == 0) masks[0] |= SocketPollIn;",
            "PollSocketEvents(pollManager, sockets, masks, waitMs);",
            "for (int i = pending.Count - 1; i >= 0; --i)",
            "if (!pending[i].IsCompleted) continue;",
            "pending[i].GetAwaiter().GetResult();",
            "pending.RemoveAt(pending.Count - 1);",
            "if (reservationFull && (released || (ready & PollEventFlags.PollCompletion) != 0))",
            "reservationFull = !SubmitEcho(received, pending);",
            "while (!reservationFull && !control.StopRequested && server.Recv(received, RecvFlags.DontWait))",
            "reservationFull = !SubmitEcho(received, pending);",
            "private static bool SubmitEcho(",
            "received.FirstPart().Copy();",
            "received.Parts[1].Copy()",
            "SendSubmission submission = send.Async();",
            "if (submission.Result == SubmitResult.Backpressured) pending.Add(submission.Admitted); return true;",
            "ex.Result == ZlinkSubmitException.ErrorCode.Backpressured && IsWouldBlock(ex.NativeErrno)) { return false;");

        const string streamFile = "PerfMultiStreamServer.cs";
        string stream = ReadSourceForOrderedChecks(Path.Combine(sourceRoot,
            streamFile));
        AssertSourceOrder(stream, streamFile,
            "private static async Task DispatchAsync(",
            "PollEventFlags.PollIn | PollEventFlags.PollCompletion;",
            "poller.Add(server, inputEvents, 0);",
            "SendSubmission submission = server.Send(packet.Route) .Message(packet.Payload).Async(cancellationToken);",
            "await submission.Admitted.ConfigureAwait(false);");
    }

    [Fact]
    public void multi_request_perf_advances_sequence_only_on_admission()
    {
        string file = Path.Combine(BindingRoot(), "perf", "multi",
            "Zlink.BindingBench.Multi", "src", "PerfMultiSocketReqRep.cs");
        string source = ReadSourceForOrderedChecks(file);
        AssertSourceOrder(source, file,
            "void RecordAdmission(ClientSlot slot)",
            "slot.NextSeq++;",
            "schedule?.Accepted(",
            "RequestSubmission Submit(ClientSlot slot)");
        Assert.DoesNotContain("slot.NextSeq = seq + 1", source);
        AssertSourceOrder(source, file,
            "await submission.Admitted.ConfigureAwait(false);",
            "RecordAdmission(slot);",
            "slot.CompleteAdmission();");
        AssertSourceOrder(source, file,
            "if (submission.Result == SubmitResult.Ok)",
            "RecordAdmission(slot);",
            "else if (submission.Result == SubmitResult.Backpressured)");
    }

    [Fact]
    public void single_request_perf_polls_completions_inline_and_rejects_backpressure()
    {
        const string file = "PerfReqRep.cs";
        string source = ReadSourceForOrderedChecks(Path.Combine(BindingRoot(),
            "perf", "single", "Zlink.BindingBench", "src", file));

        AssertSourceOrder(source, file,
            "poller.Add(requester, PollEventFlags.PollCompletion, 0);",
            "return batch.Run(requester, replier, RunBatch);",
            "void RunBatch()",
            "RequestSubmission submitted = operation.Async();",
            "if (submitted.Result != SubmitResult.Ok)",
            "pending[i] = submitted.Reply;",
            "int remaining = batch.Count;",
            "while (remaining > 0)",
            "TimeSpan timeout = batch.BatchWaitTimeout();",
            "poller.Wait(events, timeout);",
            "int before = remaining;",
            "for (int i = 0; i < remaining;)",
            "var completion = pending[i]!;",
            "if (!completion.IsCompleted) { i++; continue; }",
            "long completedAt = Stopwatch.GetTimestamp();",
            "var parts = completion.GetAwaiter().GetResult();",
            "pending[i] = pending[--remaining]; pending[remaining] = null;",
            "batch.Record(parts, completedAt);",
            "finally { DisposeParts(parts); }",
            "if (remaining == before && timeout == TimeSpan.Zero) throw new TimeoutException(");
        Assert.Single(Regex.Matches(source, @"\bpoller\.Wait\("));
        // Every non-OK submission, including BACKPRESSURED, fails at the call site.
        Assert.Matches(
            @"if \(submitted\.Result != SubmitResult\.Ok\) (?:\{ )?throw new InvalidOperationException\(",
            source);
        Assert.DoesNotMatch(@"\b(?:await|async)\b", source);
        Assert.DoesNotContain(".Admitted", source, StringComparison.Ordinal);
        Assert.DoesNotContain(".Timeout(", source, StringComparison.Ordinal);
        Assert.DoesNotContain("RequestTimeout", source, StringComparison.Ordinal);
        Assert.DoesNotContain(".ContinueWith(", source, StringComparison.Ordinal);
        Assert.DoesNotContain("Task.Run(", source, StringComparison.Ordinal);
        Assert.DoesNotContain("new Thread(", source, StringComparison.Ordinal);
    }

    [Fact]
    public void internal_runtime_namespaces_stay_under_runtime()
    {
        string source = ReadZlinkSource();
        string[] forbidden =
        {
            "namespace Systems.Zlink.Native",
            "namespace Systems.Zlink.Sockets.Internal",
            "using Systems.Zlink.Native",
            "using Systems.Zlink.Sockets.Internal"
        };

        var violations = new List<string>();
        foreach (string token in forbidden)
        {
            if (source.Contains(token, StringComparison.Ordinal))
                violations.Add(token);
        }

        Assert.Empty(violations);
    }

    [Fact]
    public void public_contract_source_does_not_depend_on_runtime_namespaces()
    {
        string source = ReadSourceTree(Path.Combine(
            BindingRoot(), "src", "Zlink", "Contracts"));

        Assert.DoesNotContain("using Systems.Zlink.Runtime", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("Systems.Zlink.Runtime.", source,
            StringComparison.Ordinal);
    }

    [Fact]
    public void runtime_public_declarations_are_partial_implementations_of_contract_types()
    {
        string bindingRoot = BindingRoot();
        var contractTypes = ReadPublicTypeDeclarations(
            Path.Combine(bindingRoot, "src", "Zlink", "Contracts"));
        string runtimeRoot = Path.Combine(bindingRoot, "src", "Zlink", "Runtime");
        var runtimeTypes = ReadPublicTypeDeclarationLocations(runtimeRoot);
        var violations = FindRuntimePublicDeclarationViolations(
            contractTypes, runtimeTypes);

        Assert.Empty(violations);
    }

    [Theory]
    [InlineData("", "public unsafe class RuntimeLeak { }")]
    [InlineData("", "public class Owner { public new class RuntimeLeak { } }")]
    [InlineData("public enum RuntimeLeak { Value = 0 }",
        "public enum RuntimeLeak { Value = 0 }")]
    public void runtime_public_declaration_scanner_rejects_modifier_and_nested_loopholes(
        string contractSource, string runtimeSource)
    {
        var declarations = ReadPublicTypeDeclarations(runtimeSource,
            "mutation.cs").ToList();
        var contractTypes = ReadPublicTypeDeclarations(contractSource,
                "contract.cs")
            .Select(declaration => declaration.TypeName)
            .ToHashSet(StringComparer.Ordinal);
        var violations = FindRuntimePublicDeclarationViolations(
            contractTypes, declarations);

        Assert.Contains("mutation.cs:RuntimeLeak", violations);
    }

    private static string ReadZlinkSource([CallerFilePath] string file = "")
    {
        string sourceRoot = Path.Combine(BindingRoot(file), "src", "Zlink");
        var chunks = new List<string>();
        foreach (string path in Directory.EnumerateFiles(sourceRoot, "*.cs",
                     SearchOption.AllDirectories))
        {
            if (path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}",
                    StringComparison.Ordinal))
                continue;
            if (path.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}",
                    StringComparison.Ordinal))
                continue;
            chunks.Add(File.ReadAllText(path));
        }
        return string.Join('\n', chunks);
    }

    private static string ReadSampleAndPerfSource([CallerFilePath] string file = "")
    {
        string bindingRoot = BindingRoot(file);
        string[] roots =
        {
            Path.Combine(bindingRoot, "samples"),
            Path.Combine(bindingRoot, "perf")
        };
        var chunks = new List<string>();
        foreach (string root in roots)
        {
            foreach (string path in Directory.EnumerateFiles(root, "*.cs",
                         SearchOption.AllDirectories))
            {
                if (path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}",
                        StringComparison.Ordinal))
                    continue;
                if (path.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}",
                        StringComparison.Ordinal))
                    continue;
                chunks.Add(File.ReadAllText(path));
            }
        }
        return string.Join('\n', chunks);
    }

    private static string BindingRoot([CallerFilePath] string file = "")
    {
        string repoRoot = Path.GetFullPath(Path.Combine(
            Path.GetDirectoryName(file)!,
            "..", "..", "..", ".."));
        return Path.Combine(repoRoot, "bindings", "dotnet");
    }

    private static string ReadSourceForOrderedChecks(string path)
    {
        string source = File.ReadAllText(path);
        source = Regex.Replace(source, @"(?m)^[ \t]*//[^\r\n]*", "");
        return Regex.Replace(source, @"\s+", " ");
    }

    private static void AssertSourceOrder(string source, string file,
        params string[] fragments)
    {
        int position = 0;
        foreach (string fragment in fragments)
        {
            int found = source.IndexOf(fragment, position, StringComparison.Ordinal);
            Assert.True(found >= 0, $"{file} is missing or has reordered `{fragment}`.");
            position = found + fragment.Length;
        }
    }

    private static HashSet<string> ReadPublicTypeDeclarations(string root)
    {
        var declarations = new HashSet<string>(StringComparer.Ordinal);
        foreach (string path in Directory.EnumerateFiles(root, "*.cs",
                     SearchOption.AllDirectories))
        {
            string source = File.ReadAllText(path);
            foreach (var declaration in ReadPublicTypeDeclarations(source, path))
                declarations.Add(declaration.TypeName);
        }
        return declarations;
    }

    private static string ReadSourceTree(string root)
    {
        var chunks = new List<string>();
        foreach (string path in Directory.EnumerateFiles(root, "*.cs",
                     SearchOption.AllDirectories))
            chunks.Add(File.ReadAllText(path));
        return string.Join('\n', chunks);
    }

    private static List<(string TypeName, string Path, bool IsPartial)>
        ReadPublicTypeDeclarationLocations(
        string root)
    {
        var declarations = new List<(string TypeName, string Path, bool IsPartial)>();
        foreach (string path in Directory.EnumerateFiles(root, "*.cs",
                     SearchOption.AllDirectories))
        {
            string source = File.ReadAllText(path);
            declarations.AddRange(ReadPublicTypeDeclarations(source, path));
        }
        return declarations;
    }

    private static IEnumerable<(string TypeName, string Path, bool IsPartial)>
        ReadPublicTypeDeclarations(string source, string path)
    {
        foreach (Match match in PublicNamedTypeDeclaration.Matches(source))
            yield return (match.Groups["Name"].Value, path,
                HasModifier(match.Groups["Modifiers"].Value, "partial"));

        foreach (Match match in PublicDelegateDeclaration.Matches(source))
            yield return (match.Groups["Name"].Value, path, false);
    }

    private static bool HasModifier(string modifiers, string expected)
    {
        foreach (string modifier in modifiers.Split((char[]?)null,
                     StringSplitOptions.RemoveEmptyEntries))
        {
            if (string.Equals(modifier, expected, StringComparison.Ordinal))
                return true;
        }
        return false;
    }

    private static List<string> FindRuntimePublicDeclarationViolations(
        HashSet<string> contractTypes,
        IEnumerable<(string TypeName, string Path, bool IsPartial)> runtimeTypes)
    {
        var violations = new List<string>();
        foreach (var runtimeType in runtimeTypes)
        {
            if (!contractTypes.Contains(runtimeType.TypeName)
                || !runtimeType.IsPartial)
                violations.Add($"{runtimeType.Path}:{runtimeType.TypeName}");
        }
        return violations;
    }
}
