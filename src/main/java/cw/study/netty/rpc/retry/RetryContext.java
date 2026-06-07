package cw.study.netty.rpc.retry;

import cw.study.netty.rpc.loadbalance.LoadBalancer;
import cw.study.netty.rpc.messsage.Response;
import cw.study.netty.rpc.register.ServiceMetadata;
import lombok.Data;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/9 21:33
 */
@Data
public class RetryContext {

    private ServiceMetadata failService;

    private List<ServiceMetadata> serviceMetadataList;

    private Function<ServiceMetadata, CompletableFuture<Response>> doRpcFunction;

    private LoadBalancer loadBalancer;

    private long methodTimeoutMs;

    private long requestTimeoutMs;

    public CompletableFuture<Response> doRpc(ServiceMetadata serviceMetadata) {
        return doRpcFunction.apply(serviceMetadata);
    }

}
