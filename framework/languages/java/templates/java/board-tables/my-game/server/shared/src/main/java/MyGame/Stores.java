package MyGame;

import org.springframework.context.annotation.*;

import systems.zlink.framework.locations.etcd.*;

import java.util.List;

@Configuration(proxyBeanMethods = false)
public class Stores {
    @Bean(destroyMethod = "close")
    public ZLinkEtcdLocationStore locations(NodeConfig config) {
        return new ZLinkEtcdLocationStore(
                new ZLinkEtcdLocationOptions()
                        .setEndpoints(List.of(config.locationEndpoint()))
                        .setNamespace(config.locationNamespace()));
    }
}
