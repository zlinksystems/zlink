package systems.zlink.framework.runtime.messaging;

import com.google.protobuf.ByteString;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** Immutable metadata builder for application calls. */
public final class ZLinkApplicationMetadata {
    private static final ZLinkApplicationMetadata EMPTY = new ZLinkApplicationMetadata(Map.of());

    private final Map<String, String> values;
    private volatile ValidatedFrame validatedFrame;

    private ZLinkApplicationMetadata(Map<String, String> values) {
        this.values = values;
    }

    public static ZLinkApplicationMetadata empty() {
        return EMPTY;
    }

    public static ZLinkApplicationMetadata copyOf(Map<String, String> metadata) {
        Objects.requireNonNull(metadata, "metadata");
        if (metadata.isEmpty()) {
            return EMPTY;
        }
        LinkedHashMap<String, String> copy = new LinkedHashMap<>();
        metadata.forEach(
                (key, value) ->
                        copy.put(requireKey(key), Objects.requireNonNull(value, "metadata value")));
        return new ZLinkApplicationMetadata(Collections.unmodifiableMap(copy));
    }

    public ZLinkApplicationMetadata with(String key, String value) {
        LinkedHashMap<String, String> copy = new LinkedHashMap<>(values);
        copy.put(requireKey(key), Objects.requireNonNull(value, "metadata value"));
        return new ZLinkApplicationMetadata(Collections.unmodifiableMap(copy));
    }

    public ZLinkApplicationMetadata withAll(Map<String, String> metadata) {
        Objects.requireNonNull(metadata, "metadata");
        if (metadata.isEmpty()) {
            return this;
        }
        LinkedHashMap<String, String> copy = new LinkedHashMap<>(values);
        metadata.forEach(
                (key, value) ->
                        copy.put(requireKey(key), Objects.requireNonNull(value, "metadata value")));
        return new ZLinkApplicationMetadata(Collections.unmodifiableMap(copy));
    }

    public Map<String, String> values() {
        return values;
    }

    public MetadataFrame frame() {
        var result = validatedFrame;
        if (result == null) {
            synchronized (this) {
                result = validatedFrame;
                if (result == null) {
                    var frame = frameOf(values);
                    var error = values.isEmpty() ? null : ServiceWireValidator.validate(frame);
                    result = new ValidatedFrame(frame, error);
                    validatedFrame = result;
                }
            }
        }
        var error = result.error();
        if (error != null) {
            throw invalid(error.rule() + " at " + error.field());
        }
        return result.frame();
    }

    private record ValidatedFrame(MetadataFrame frame, ServiceWireValidator.ValidationError error) {}

    /** Projects metadata when its enclosing record owns validation. */
    public static MetadataFrame frameOf(Map<String, String> values) {
        if (values.isEmpty()) return MetadataFrame.getDefaultInstance();
        var order = ByteString.unsignedLexicographicalComparator();
        var entries = values.entrySet().stream()
                .map(entry -> ServiceWireV1.MetadataEntry.newBuilder()
                        .setKey(entry.getKey()).setValue(entry.getValue()).build())
                .sorted(Comparator.comparing(ServiceWireV1.MetadataEntry::getKeyBytes, order))
                .toList();
        return MetadataFrame.newBuilder().addAllItems(entries).build();
    }

    public static Map<String, String> values(MetadataFrame frame) {
        if (frame.getItemsCount() == 0) return Map.of();
        var values = new LinkedHashMap<String, String>();
        for (var entry : frame.getItemsList()) values.put(entry.getKey(), entry.getValue());
        return Collections.unmodifiableMap(values);
    }

    private static String requireKey(String key) {
        Objects.requireNonNull(key, "metadata key");
        if (key.isEmpty()) {
            throw invalid("application metadata key must not be empty");
        }
        return key;
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }

}
