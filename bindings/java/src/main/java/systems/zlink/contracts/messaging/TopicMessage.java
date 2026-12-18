/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.contracts.messaging;

import systems.zlink.contracts.errors.ErrorCategory;
import systems.zlink.contracts.errors.ZlinkException;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.internal.ContractAccess;
import systems.zlink.internal.NativeErrorCodes;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/** Topic-aware recv result used by raw subscription paths. */
public final class TopicMessage implements AutoCloseable {
    private RoutingId routingId;
    private String topic;
    private List<Message> parts;
    private boolean closed;
    // Reusable single-element parts list for the subscribe hot path so a
    // steady stream of single-part deliveries does not allocate a fresh
    // immutable List per message (parity with Received.populateRoutedSinglePart
    // zero-realloc reuse).
    private ArrayList<Message> reusableSingle;
    private List<Message> reusableSingleView;

    static {
        ContractAccess.register(new ContractAccess.TopicMessageAccess() {
            @Override
            public TopicMessage create(RoutingId routingId, String topicId,
                                       Message[] parts) {
                return new TopicMessage(routingId, topicId, parts);
            }

            @Override
            public void adoptSingle(TopicMessage target, RoutingId routingId,
                                    String topicId, Message part) {
                target.adoptSingle(routingId, topicId, part);
            }

            @Override
            public void adoptParts(TopicMessage target, RoutingId routingId,
                                   String topicId, Message[] parts) {
                target.adoptParts(routingId, topicId, parts);
            }
        });
    }

    public TopicMessage() {
        this(null, "", null);
    }

    TopicMessage(RoutingId routingId, String topicId, Message[] parts) {
        this.routingId = routingId;
        this.topic = topicId == null ? "" : topicId;
        this.parts = parts == null ? List.of() : List.of(parts);
    }

    void adoptSingle(RoutingId routingId, String topicId, Message part) {
        close();
        ArrayList<Message> slot = reusableSingle;
        if (slot == null) {
            slot = new ArrayList<>(1);
            reusableSingle = slot;
            reusableSingleView = Collections.unmodifiableList(slot);
            slot.add(part);
        } else if (slot.isEmpty()) {
            slot.add(part);
        } else {
            slot.set(0, part);
        }
        this.routingId = routingId;
        this.topic = topicId == null ? "" : topicId;
        this.parts = reusableSingleView;
        this.closed = false;
    }

    void adoptParts(RoutingId routingId, String topicId, Message[] parts) {
        List<Message> ownedParts = List.of(parts);
        close();
        this.routingId = routingId;
        this.topic = topicId == null ? "" : topicId;
        this.parts = ownedParts;
        this.closed = false;
    }

    public Optional<RoutingId> getRoutingId() {
        return Optional.ofNullable(routingId);
    }

    public String topic() {
        return topic;
    }

    /** Returns the payload parts as an immutable view. */
    public List<Message> parts() {
        return parts;
    }

    /** Returns whether the payload contains exactly one part. */
    public boolean isSinglePart() {
        return parts.size() == 1;
    }

    /** Returns the first payload part. */
    public Message firstPart() {
        if (parts.isEmpty())
            throw ZlinkException.fromErrno(ErrorCategory.RECV, NativeErrorCodes.EINVAL);
        return parts.get(0);
    }

    /** Returns the single payload part, or throws when the payload is multipart. */
    public Message singlePartOrThrow() {
        if (!isSinglePart()) {
            throw new ZlinkRecvException(RecvResult.NOT_SUPPORTED);
        }
        return parts.get(0);
    }

    @Override
    public void close() {
        if (closed)
            return;
        closed = true;
        RuntimeException failure = null;
        for (int index = 0; index < parts.size(); index++) {
            try {
                parts.get(index).closeFromOwner();
            } catch (RuntimeException ex) {
                if (failure == null)
                    failure = ex;
            }
        }
        if (failure != null)
            throw failure;
    }
}
