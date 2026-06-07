package cw.study.netty.rpc.consumer;


import cw.study.netty.rpc.exception.LimitException;
import cw.study.netty.rpc.limit.ConcurrencyLimiter;
import cw.study.netty.rpc.limit.Limiter;
import cw.study.netty.rpc.limit.RateLimiter;
import cw.study.netty.rpc.messsage.Request;
import cw.study.netty.rpc.messsage.Response;
import cw.study.netty.rpc.register.ServiceMetadata;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * @author thisdcw
 * @date 2026年06月07日 22:31
 */
@Slf4j
public class InFlightRequestManger {

    //在途请求
    private final Map<Integer, CompletableFuture<Response>> inFlightRequestTable;

    private final HashedWheelTimer timeoutTimer;

    private final Map<ServiceMetadata, Limiter> channelLimiterMap;

    private final Limiter globalLimiter;

    private final ConsumerProperties consumerProperties;

    public InFlightRequestManger(ConsumerProperties consumerProperties) {
        this.inFlightRequestTable = new ConcurrentHashMap<>();
        this.timeoutTimer = new HashedWheelTimer(100, TimeUnit.MILLISECONDS, 256);
        this.globalLimiter = new ConcurrencyLimiter(consumerProperties.getRpcPerSecond());
        this.channelLimiterMap = new ConcurrentHashMap<>();
        this.consumerProperties = consumerProperties;
    }

    public CompletableFuture<Response> inFlightRequest(Request request, long timeoutMs, ServiceMetadata serviceMetadata) {

        CompletableFuture<Response> responseFuture = new CompletableFuture<>();

        if (!globalLimiter.tryAcquire()) {
            responseFuture.completeExceptionally(new LimitException("全局限流,当前在途请求超过阈值"));
            return responseFuture;
        }

        Limiter channelLimiter = channelLimiterMap.computeIfAbsent(serviceMetadata, k -> new RateLimiter(consumerProperties.getRpcPerChannel()));
        if (!channelLimiter.tryAcquire()) {
            responseFuture.completeExceptionally(new LimitException("channel限流,当前在途请求超过阈值"));
            return responseFuture;
        }
        inFlightRequestTable.put(request.getRequestId(), responseFuture);

        Timeout timeout = timeoutTimer.newTimeout((t) -> {
                    responseFuture.completeExceptionally(new TimeoutException());
                }, timeoutMs,
                TimeUnit.MILLISECONDS);

        responseFuture.whenComplete((r, e) -> {
            inFlightRequestTable.remove(request.getRequestId());
            globalLimiter.release();
            channelLimiter.release();
            timeout.cancel();
        });

        return responseFuture;
    }

    public boolean completeRequest(int requestId, Response response) {

        CompletableFuture<Response> future = inFlightRequestTable.remove(requestId);
        if (future == null) {
            log.warn("request Id: {} 空闲返回", requestId);
            return false;
        }

        return future.complete(response);
    }

    public boolean completeRequestExceptionally(int requestId, Exception exception) {

        CompletableFuture<Response> future = inFlightRequestTable.remove(requestId);
        if (future == null) {
            log.warn("request Id: {} 空闲异常", requestId, exception);
            return false;
        }

        return future.completeExceptionally(exception);
    }

}
