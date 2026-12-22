/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.perf.comparison.Comparison.PeerWindow;

import java.util.Map;
import java.util.function.Consumer;

final class JavaTargetHandlingTest extends TargetHandlingContract {
    @Override
    String mainClass() {
        return "systems.zlink.perf.comparison.JavaComparison";
    }

    @Override
    Map<String, ?> serve(
            RouterSocket socket,
            Context context,
            PeerWindow window,
            Handler handler,
            Consumer<Throwable> workerFailed)
            throws Exception {
        return JavaRouterPeer.serve(socket, context, window, handler::handle, workerFailed);
    }

    @Override
    void handle(
            RouterSocket socket,
            String mode,
            String cell,
            String payload,
            PeerWindow window,
            Received envelope)
            throws Exception {
        JavaRouterPeer.handle(socket, mode, cell, payload, window, envelope);
    }
}
