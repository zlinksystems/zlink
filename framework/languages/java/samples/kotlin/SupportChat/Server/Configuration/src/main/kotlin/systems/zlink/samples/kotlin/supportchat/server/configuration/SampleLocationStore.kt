package systems.zlink.samples.kotlin.supportchat.server.configuration

import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore

object SampleLocationStore {
    fun create(topology: SampleTopology): ZLinkEtcdLocationStore =
        ZLinkEtcdLocationStore(
            ZLinkEtcdLocationOptions()
                .setEndpoints(listOf(topology.location().endpoint))
                .setNamespace(topology.location().namespace)
        )
}
