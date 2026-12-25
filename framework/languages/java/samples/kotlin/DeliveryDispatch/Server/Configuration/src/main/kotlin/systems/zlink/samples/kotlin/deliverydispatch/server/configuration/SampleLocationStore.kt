package systems.zlink.samples.kotlin.deliverydispatch.server.configuration

import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore

object SampleLocationStore {
    fun create(): ZLinkEtcdLocationStore =
        ZLinkEtcdLocationStore(
            ZLinkEtcdLocationOptions()
                .setEndpoints(listOf(SampleTopology.LocationEndpoint))
                .setNamespace(SampleTopology.LocationNamespace)
        )
}
