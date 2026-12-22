package systems.zlink.framework.kotlin

import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.ThreadContextElement
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext

internal object ZLinkCoroutineInvocationContext {
    fun capture(dispatcher: CoroutineDispatcher): CoroutineContext =
        dispatcher + InvocationContexts.capture()
}

// Private top-level declarations compile to package-private JVM classes, so this file adds
// nothing to the public JVM surface beyond ZLinkCoroutineInvocationContext.capture.
private object InvocationContexts {
    private val EMPTY_STATE =
        InvocationState(
            ZLinkSuspendInvocationContext.Snapshot(null, null, null, null, null, null),
            null,
        )
    private val EMPTY_ELEMENT = InvocationContextElement(EMPTY_STATE)

    /**
     * A thread without any state still yields an element: it installs that absence, so a thread
     * that resumes the coroutine inside another turn cannot lend that turn to the handler.
     */
    fun capture(): InvocationContextElement {
        val state = currentState()
        return if (state === EMPTY_STATE) EMPTY_ELEMENT else InvocationContextElement(state)
    }

    fun currentState(): InvocationState {
        val flow = ZLinkFlowContext.current()
        return if (flow == null && ZLinkSuspendInvocationContext.isEmpty()) EMPTY_STATE
        else InvocationState(ZLinkSuspendInvocationContext.snapshot(), flow)
    }
}

private object InvocationContextKey : CoroutineContext.Key<InvocationContextElement>

private class InvocationState(
    private val invocation: ZLinkSuspendInvocationContext.Snapshot,
    private val flow: ZLinkFlowContext.State?,
) {
    fun restore() {
        ZLinkSuspendInvocationContext.restore(invocation)
        val local = ZLinkFlowContext.threadLocal()
        if (flow == null) local.remove() else local.set(flow)
    }
}

/**
 * One element carries every invocation thread-local across coroutine thread switches. It is
 * immutable and the replaced state travels through the return value of [updateThreadContext], so
 * coroutines may share an instance.
 */
private class InvocationContextElement(private val captured: InvocationState) :
    AbstractCoroutineContextElement(InvocationContextKey), ThreadContextElement<InvocationState> {
    override fun updateThreadContext(context: CoroutineContext): InvocationState {
        val previous = InvocationContexts.currentState()
        captured.restore()
        return previous
    }

    override fun restoreThreadContext(context: CoroutineContext, oldState: InvocationState) {
        oldState.restore()
    }
}
