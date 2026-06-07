package cw.study.netty.rpc.retry;

import cw.study.netty.rpc.exception.RPCException;
import cw.study.netty.rpc.messsage.Response;
import cw.study.netty.rpc.register.ServiceMetadata;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/9 22:17
 */
public class ForkingRetry implements RetryPolicy {

    @Override
    public Response retry(RetryContext context) throws Exception {

        List<ServiceMetadata> serviceMetadataList = context.getServiceMetadataList();
        serviceMetadataList.remove(context.getFailService());
        if (serviceMetadataList.isEmpty()) {
            throw new RPCException("没有可重试的 provider");
        }

        CompletableFuture[] future = new CompletableFuture[serviceMetadataList.size()];
        for (int i = 0; i < serviceMetadataList.size(); i++) {
            future[i] = context.doRpc(serviceMetadataList.get(i));
        }

        CompletableFuture<Object> mainFuture = CompletableFuture.anyOf(future);

        return  (Response)mainFuture.get(Math.min(context.getRequestTimeoutMs(), context.getMethodTimeoutMs()), TimeUnit.MILLISECONDS);
    }
}
