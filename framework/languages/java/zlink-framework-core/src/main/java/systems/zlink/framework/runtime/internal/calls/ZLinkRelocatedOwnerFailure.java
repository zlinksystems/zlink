/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.calls;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue.RelocatedOwnerException;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/** Recognizes a queue rejection raised after its owner relocated, through completion wrappers. */
public final class ZLinkRelocatedOwnerFailure {
    private ZLinkRelocatedOwnerFailure() {}

    public static boolean matches(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current instanceof RelocatedOwnerException;
    }
}
