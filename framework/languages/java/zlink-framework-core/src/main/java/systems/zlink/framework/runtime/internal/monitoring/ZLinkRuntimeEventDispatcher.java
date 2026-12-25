package systems.zlink.framework.runtime.internal.monitoring;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import systems.zlink.framework.monitoring.ZLinkFrameworkRuntimeStatus;

import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

public final class ZLinkRuntimeEventDispatcher {
    private static final String RUNTIME_ERROR_EVENT = "zlink.runtime_error";
    public static final String WRONG_CHANNEL_EVENT = "zlink.runtime.client_server.wrong_channel";
    public static final String REPLY_WAIT_STALLED_EVENT =
            "zlink.runtime.client_server.reply_wait_stalled";
    private static final Logger LOGGER = LoggerFactory.getLogger("systems.zlink.framework.runtime");
    private final CopyOnWriteArrayList<Consumer<WrongChannelEvent>> wrongChannelListeners =
            new CopyOnWriteArrayList<>();

    public record WrongChannelEvent(
            String event,
            String serverChannel,
            String messageChannel,
            String senderRid,
            String senderAddress) {}

    public AutoCloseable addWrongChannelListener(Consumer<WrongChannelEvent> listener) {
        Objects.requireNonNull(listener, "listener");
        wrongChannelListeners.add(listener);
        return () -> wrongChannelListeners.remove(listener);
    }

    public void publishClientServerWrongChannel(
            String serverChannel, String messageChannel, String senderRid, String senderAddress) {
        String resolvedRid = senderRid == null || senderRid.isBlank() ? "unknown" : senderRid;
        String resolvedAddress =
                senderAddress == null || senderAddress.isBlank() ? "unknown" : senderAddress;
        LOGGER.atError()
                .addKeyValue("event", WRONG_CHANNEL_EVENT)
                .addKeyValue("server_channel", serverChannel)
                .addKeyValue("message_channel", messageChannel)
                .addKeyValue("sender_rid", resolvedRid)
                .addKeyValue("sender_address", resolvedAddress)
                .log(
                        "event={} server_channel={} message_channel={} sender_rid={}"
                                + " sender_address={}",
                        WRONG_CHANNEL_EVENT,
                        serverChannel,
                        messageChannel,
                        resolvedRid,
                        resolvedAddress);
        if (!wrongChannelListeners.isEmpty()) {
            WrongChannelEvent record =
                    new WrongChannelEvent(
                            WRONG_CHANNEL_EVENT,
                            serverChannel,
                            messageChannel,
                            resolvedRid,
                            resolvedAddress);
            for (Consumer<WrongChannelEvent> listener : wrongChannelListeners) {
                listener.accept(record);
            }
        }
    }

    public static void publishClientServerReplyWaitStalled(
            String serverChannel, String clientRid, long stallSeconds) {
        String resolvedRid = clientRid == null || clientRid.isBlank() ? "unknown" : clientRid;
        LOGGER.atError()
                .addKeyValue("event", REPLY_WAIT_STALLED_EVENT)
                .addKeyValue("server_channel", serverChannel)
                .addKeyValue("client_rid", resolvedRid)
                .addKeyValue("stall_seconds", stallSeconds)
                .log(
                        "event={} server_channel={} client_rid={} stall_seconds={}",
                        REPLY_WAIT_STALLED_EVENT,
                        serverChannel,
                        resolvedRid,
                        stallSeconds);
    }

    public void publishRuntimeTaskFailure(String taskName, Throwable failure) {
        Throwable actual = Objects.requireNonNull(failure, "failure");
        LOGGER.atError()
                .setCause(actual)
                .addKeyValue("event", RUNTIME_ERROR_EVENT)
                .addKeyValue("kind", "runtime_task_exception")
                .addKeyValue("task", taskName)
                .addKeyValue("exception_type", actual.getClass().getName())
                .log("ZLink runtime task failed");
    }

    public void publishHostStatus(ZLinkFrameworkRuntimeStatus status) {
        publishHostStatus(status, null, null);
    }

    public void publishHostStatus(
            ZLinkFrameworkRuntimeStatus status, String stage, Throwable failure) {
        Objects.requireNonNull(status, "status");
        var event =
                LOGGER.atInfo()
                        .addKeyValue("event", "zlink.runtime_status_changed")
                        .addKeyValue("state", status.state())
                        .addKeyValue("sequence", status.sequence());
        if (failure != null) {
            String message =
                    String.valueOf(failure.getMessage()).replace("\r", "\\r").replace("\n", "\\n");
            event.addKeyValue("stage", stage)
                    .addKeyValue("exception_type", failure.getClass().getName())
                    .addKeyValue("exception_message", message);
            Throwable cause = failure;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            String causeMessage =
                    String.valueOf(cause.getMessage()).replace("\r", "\\r").replace("\n", "\\n");
            event.addKeyValue("cause_type", cause.getClass().getName())
                    .addKeyValue("cause_message", causeMessage);
            var terminal = status.terminationResult().orElseThrow();
            event.addKeyValue("outcome", terminal.outcome())
                    .addKeyValue("reason", terminal.reason());
            event.log(
                    "ZLink runtime termination outcome={} reason={} stage={} exception_type={}"
                            + " exception_message={} cause_type={} cause_message={}",
                    terminal.outcome(),
                    terminal.reason(),
                    stage,
                    failure.getClass().getName(),
                    message,
                    cause.getClass().getName(),
                    causeMessage);
        } else {
            event.log("ZLink runtime status changed");
        }
    }
}
