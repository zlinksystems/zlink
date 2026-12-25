package MyGame;

import org.springframework.context.annotation.*;

import systems.zlink.framework.locations.etcd.*;

import java.io.File;
import java.util.List;

@Configuration(proxyBeanMethods = false)
public class Stores {
    @Bean
    public NodeConfig config() throws Exception {
        return Json.MAPPER.readValue(
                new File(System.getProperty("MyGame.config")), NodeConfig.class);
    }

    @Bean(destroyMethod = "close")
    public ZLinkEtcdLocationStore locations(NodeConfig config) {
        return new ZLinkEtcdLocationStore(
                new ZLinkEtcdLocationOptions()
                        .setEndpoints(List.of(config.locationEndpoint()))
                        .setNamespace(config.locationNamespace()));
    }
}
