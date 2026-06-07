package cw.study.netty.rpc.register;

import lombok.extern.slf4j.Slf4j;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.x.discovery.ServiceDiscovery;
import org.apache.curator.x.discovery.ServiceDiscoveryBuilder;
import org.apache.curator.x.discovery.ServiceInstance;
import org.apache.curator.x.discovery.details.JsonInstanceSerializer;

import java.util.List;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/8 20:47
 */
@Slf4j
public class ZookeeperServiceRegistry implements ServiceRegistry {

    private final static String BASE_PATH = "/cw/rpc";

    private CuratorFramework client;

    private ServiceDiscovery<ServiceMetadata> discovery;

    @Override
    public void init(RegisterConfig config) throws Exception {
        client = CuratorFrameworkFactory.builder()
                .connectString(config.getConnectStr())
                .sessionTimeoutMs(15000)
                .connectionTimeoutMs(3000)
                .retryPolicy(new ExponentialBackoffRetry(1000, 3))
                .build();

        client.start();

        discovery = ServiceDiscoveryBuilder.builder(ServiceMetadata.class)
                .client(client)
                .basePath(BASE_PATH)
                .serializer(new JsonInstanceSerializer<>(ServiceMetadata.class))
                .build();

        discovery.start();
    }

    @Override
    public void registerService(ServiceMetadata metadata) {

        try {
            ServiceInstance<ServiceMetadata> serviceInstance = ServiceInstance
                    .<ServiceMetadata>builder()
                    .address(metadata.getHost())
                    .port(metadata.getPort())
                    .name(metadata.getServiceName())
                    .payload(metadata)
                    .build();

            discovery.registerService(serviceInstance);
            discovery.start();
        } catch (Exception e) {
            log.error("{} 注册失败", metadata, e);
            throw new RuntimeException(metadata + " 注册失败");
        }


    }

    @Override
    public List<ServiceMetadata> fetchServiceList(String serviceName) throws Exception {
        return discovery.queryForInstances(serviceName)
                .stream()
                .map(ServiceInstance::getPayload)
                .toList();

    }
}
