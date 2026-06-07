package cw.study.netty.rpc.loadbalance;

import cw.study.netty.rpc.register.ServiceMetadata;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/9 20:35
 */
public class RoundRobinLoadBalancer implements LoadBalancer {

    private final AtomicInteger index = new AtomicInteger();

    @Override
    public ServiceMetadata select(List<ServiceMetadata> metadataList) {
        return metadataList.get(Math.abs(index.getAndIncrement() % metadataList.size()));
    }
}
