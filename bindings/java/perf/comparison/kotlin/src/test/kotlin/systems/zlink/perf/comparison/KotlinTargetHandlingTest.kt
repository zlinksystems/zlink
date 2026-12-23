/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison

import java.util.function.Consumer
import systems.zlink.contracts.core.Context
import systems.zlink.contracts.messaging.Received
import systems.zlink.contracts.sockets.RouterSocket
import systems.zlink.perf.comparison.Comparison.PeerWindow

internal class KotlinTargetHandlingTest : TargetHandlingContract() {
    override fun mainClass(): String = "systems.zlink.perf.comparison.KotlinComparisonKt"

    override fun serve(
        socket: RouterSocket,
        context: Context,
        window: PeerWindow,
        handler: Handler,
        workerFailed: Consumer<Throwable>,
    ): Map<String, *> =
        systems.zlink.perf.comparison.serve(
            socket,
            context,
            window,
            handler::handle,
            workerFailed::accept,
        )

    override fun handle(
        socket: RouterSocket,
        mode: String,
        cell: String,
        payload: String,
        window: PeerWindow,
        envelope: Received,
    ) {
        systems.zlink.perf.comparison.handle(socket, mode, cell, payload, window, envelope)
    }
}
