/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.shared;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;

import java.util.ArrayList;
import java.util.List;

/** Mixed game-message body shared by the raw JSON and framework JSON bench rows. */
@JsonPropertyOrder({
    "displayName",
    "gold",
    "heading",
    "hp",
    "items",
    "level",
    "mp",
    "online",
    "phase",
    "playerId",
    "roomId",
    "run",
    "sentNs",
    "seq",
    "session",
    "x",
    "y",
    "z"
})
public record BenchGamePayload(
        @JsonSetter(nulls = Nulls.FAIL) String displayName,
        long gold,
        int heading,
        long hp,
        @JsonSetter(nulls = Nulls.FAIL) List<Item> items,
        long level,
        long mp,
        boolean online,
        long phase,
        @JsonSetter(nulls = Nulls.FAIL) String playerId,
        @JsonSetter(nulls = Nulls.FAIL) String roomId,
        long run,
        long sentNs,
        long seq,
        @JsonSetter(nulls = Nulls.FAIL) String session,
        int x,
        int y,
        int z) {

    public static long timestampNow() {
        return BenchJsonStamp.timestamp(BenchMetricHeader.nowNs());
    }

    public void requireValidStamp() {
        BenchJsonStamp.requireValid(run, phase, seq);
        BenchJsonStamp.requireTimestamp(sentNs);
    }

    public boolean hasExpectedStamp(long runId, byte expectedPhase, long index) {
        return BenchJsonStamp.matches(run, phase, seq, runId, expectedPhase, index)
                && BenchJsonStamp.hasValidTimestamp(sentNs);
    }

    public static BenchGamePayload create(
            int payloadSize, long runId, byte phase, long sequence, long sentNs) {
        long run = BenchJsonStamp.encodeRun(runId);
        long seq = BenchJsonStamp.encodeSequence(sequence);
        int wirePhase = BenchJsonStamp.encodePhase(phase);
        BenchJsonStamp.requireTimestamp(sentNs);
        int itemCount =
                switch (payloadSize) {
                    case 1024 -> 16;
                    case 4096 -> 88;
                    case 65536 -> 1527;
                    default ->
                            throw new IllegalArgumentException(
                                    "JSON bench implementation supports payload sizes 1024, 4096, and 65536: "
                                            + payloadSize);
                };
        List<Item> items = new ArrayList<>(itemCount);
        for (int index = 0; index < itemCount; index++) {
            int oneBased = index + 1;
            items.add(new Item(index % 9 + 1, String.format(java.util.Locale.ROOT, "item-%08d", oneBased), index % 32));
        }
        return new BenchGamePayload(
                switch (payloadSize) {
                    case 1024 -> "Player_1";
                    case 4096 -> "Play";
                    default -> "Player_1234567890";
                },
                987654321L,
                271,
                287L,
                List.copyOf(items),
                42L,
                164L,
                true,
                wirePhase,
                "player-0000000000000001",
                "room-000000000000000001",
                run,
                sentNs,
                seq,
                "session-0000000000000001",
                -123456,
                7890,
                654321);
    }

    public record Item(int count, @JsonSetter(nulls = Nulls.FAIL) String id, int slot) {}
}
