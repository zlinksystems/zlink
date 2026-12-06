package systems.zlink.framework.perf.servers.channel;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.perf.Measurement;
import systems.zlink.framework.perf.PerfEchoRequest;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public final class ChannelSendHandler implements ZLinkSendHandler<PerfEchoRequest> {
    private final Measurement measurement;

    public ChannelSendHandler(Measurement measurement) {
        this.measurement = measurement;
    }

    @Override
    public CompletionStage<Void> handle(PerfEchoRequest request, ZLinkMessageContext context) {
        measurement.handlerEnter();
        try {
            measurement.validateRequest(request);
            measurement.recordFirstSendProbe(request.correlationId());
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException error) {
            measurement.recordDiagnostic(error);
            throw error;
        } finally {
            measurement.handlerExit();
        }
    }
}
