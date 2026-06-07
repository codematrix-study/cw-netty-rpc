package cw.study.netty.rpc.loadbalance;

import cw.study.netty.rpc.register.ServiceMetadata;

import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/9 20:35
 */
public class RandomLoadBalancer implements LoadBalancer {

    private final Random random = new Random();

    @Override
    public ServiceMetadata select(List<ServiceMetadata> metadataList) {
        return metadataList.get(Math.abs(random.nextInt(0, metadataList.size())));
    }
}
