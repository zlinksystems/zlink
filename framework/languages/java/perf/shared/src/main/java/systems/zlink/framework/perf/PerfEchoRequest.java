package systems.zlink.framework.perf;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import org.jspecify.annotations.Nullable;

// Perf spec §12/§15.2. Mutable only so §11.4 can retain one typed request per logical stream.
@JsonPropertyOrder({
    "runId",
    "cellId",
    "resetSeq",
    "phase",
    "clientId",
    "sequence",
    "correlationId",
    "sentTicks",
    "clockDomainId",
    "returnSpotId",
    "returnChannel",
    "payload"
})
public final class PerfEchoRequest {
    private final String runId;
    private final String cellId;
    private String resetSeq;
    private String phase;
    private final int clientId;
    private String sequence;
    private String correlationId;
    private String sentTicks;
    private final String clockDomainId;
    @Nullable private final String returnSpotId;
    @Nullable private final String returnChannel;
    private final String payload;

    @JsonCreator
    public PerfEchoRequest(
            @JsonProperty("runId") String runId,
            @JsonProperty("cellId") String cellId,
            @JsonProperty("resetSeq") String resetSeq,
            @JsonProperty("phase") String phase,
            @JsonProperty("clientId") int clientId,
            @JsonProperty("sequence") String sequence,
            @JsonProperty("correlationId") String correlationId,
            @JsonProperty("sentTicks") String sentTicks,
            @JsonProperty("clockDomainId") String clockDomainId,
            @JsonProperty("returnSpotId") @Nullable String returnSpotId,
            @JsonProperty("returnChannel") @Nullable String returnChannel,
            @JsonProperty("payload") String payload) {
        this.runId = runId;
        this.cellId = cellId;
        this.resetSeq = resetSeq;
        this.phase = phase;
        this.clientId = clientId;
        this.sequence = sequence;
        this.correlationId = correlationId;
        this.sentTicks = sentTicks;
        this.clockDomainId = clockDomainId;
        this.returnSpotId = returnSpotId;
        this.returnChannel = returnChannel;
        this.payload = payload;
    }

    @JsonProperty
    public String runId() {
        return runId;
    }

    @JsonProperty
    public String cellId() {
        return cellId;
    }

    @JsonProperty
    public String resetSeq() {
        return resetSeq;
    }

    @JsonProperty
    public String phase() {
        return phase;
    }

    @JsonProperty
    public int clientId() {
        return clientId;
    }

    @JsonProperty
    public String sequence() {
        return sequence;
    }

    @JsonProperty
    public String correlationId() {
        return correlationId;
    }

    @JsonProperty
    public String sentTicks() {
        return sentTicks;
    }

    @JsonProperty
    public String clockDomainId() {
        return clockDomainId;
    }

    @JsonProperty
    @Nullable
    public String returnSpotId() {
        return returnSpotId;
    }

    @JsonProperty
    @Nullable
    public String returnChannel() {
        return returnChannel;
    }

    @JsonProperty
    public String payload() {
        return payload;
    }

    public void updatePhase(String nextPhase, String nextResetSeq) {
        phase = nextPhase;
        resetSeq = nextResetSeq;
    }

    public void updateOperation(long serial, long ticks) {
        sequence = DecimalText.of(serial);
        correlationId = cellId + "/" + phase + "/" + clientId + "/" + sequence;
        sentTicks = DecimalText.of(ticks);
    }

    public PerfEchoRequest withSentTicks(long ticks) {
        return new PerfEchoRequest(
                runId,
                cellId,
                resetSeq,
                phase,
                clientId,
                sequence,
                correlationId,
                DecimalText.of(ticks),
                clockDomainId,
                returnSpotId,
                returnChannel,
                payload);
    }

    public PerfEchoRequest withReturnChannel(String channel) {
        return new PerfEchoRequest(
                runId,
                cellId,
                resetSeq,
                phase,
                clientId,
                sequence,
                correlationId,
                sentTicks,
                clockDomainId,
                returnSpotId,
                channel,
                payload);
    }

    public PerfEchoRequest withReturnSpotId(String spotId) {
        return new PerfEchoRequest(
                runId,
                cellId,
                resetSeq,
                phase,
                clientId,
                sequence,
                correlationId,
                sentTicks,
                clockDomainId,
                spotId,
                returnChannel,
                payload);
    }
}
