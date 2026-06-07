package cw.study.netty.rpc.loadbalance;

import cw.study.netty.rpc.register.ServiceMetadata;

import java.util.List;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/9 20:32
 */
public interface LoadBalancer {

    ServiceMetadata select(List<ServiceMetadata> metadataList);

}
