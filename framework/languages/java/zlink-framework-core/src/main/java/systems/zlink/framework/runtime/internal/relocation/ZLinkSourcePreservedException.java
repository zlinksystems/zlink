package systems.zlink.framework.runtime.internal.relocation;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import java.util.Objects;

/** The source Preserve fence won before target commit was confirmed. */
public final class ZLinkSourcePreservedException extends ZLinkFrameworkException {
    public ZLinkSourcePreservedException() {
        this(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED);
    }

    public ZLinkSourcePreservedException(ZLinkFrameworkErrorKind kind) {
        super(
                Objects.requireNonNull(kind, "kind"),
                kind == ZLinkFrameworkErrorKind.UNAVAILABLE
                        ? "Actor Join target connection ended before relay-ready; the source"
                                + " Preserve fence won"
                        : "Actor Join target commit was not confirmed before its deadline; the"
                                + " source Preserve fence won");
    }
}
