package systems.zlink.framework.runtime.internal.relocation;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

/** The source Preserve fence won before target commit was confirmed. */
public final class ZLinkSourcePreservedException extends ZLinkFrameworkException {
    public ZLinkSourcePreservedException() {
        super(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                "Actor Join target commit was not confirmed before its deadline; the source"
                        + " Preserve fence won");
    }
}
