package systems.zlink.samples.kotlin.tictactoe.server.configuration

import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore

object SampleLocationStore {
    fun create(settings: SampleSettings): ZLinkEtcdLocationStore =
        ZLinkEtcdLocationStore(
            ZLinkEtcdLocationOptions()
                .setEndpoints(listOf(settings.locationEndpoint))
                .setNamespace(settings.locationNamespace)
        )
}
