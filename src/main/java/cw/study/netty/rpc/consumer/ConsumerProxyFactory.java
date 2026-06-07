package cw.study.netty.rpc.consumer;

import cw.study.netty.rpc.codec.CWDecoder;
import cw.study.netty.rpc.codec.RequestEncoder;
import cw.study.netty.rpc.exception.RPCException;
import cw.study.netty.rpc.loadbalance.LoadBalancer;
import cw.study.netty.rpc.loadbalance.RandomLoadBalancer;
import cw.study.netty.rpc.loadbalance.RoundRobinLoadBalancer;
import cw.study.netty.rpc.messsage.Request;
import cw.study.netty.rpc.messsage.Response;
import cw.study.netty.rpc.register.DefaultServiceRegistry;
import cw.study.netty.rpc.register.ServiceMetadata;
import cw.study.netty.rpc.register.ServiceRegistry;
import cw.study.netty.rpc.retry.*;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/6 21:43
 */
@Slf4j
public class ConsumerProxyFactory {

    //在途请求
    private final Map<Integer, CompletableFuture<Response>> inFlightRequestTable;

    public final ConnectionManager connectionManager;

    private final ServiceRegistry serviceRegistry;

    private final ConsumerProperties consumerProperties;

    private final HashedWheelTimer timeoutTimer;

    public ConsumerProxyFactory(ConsumerProperties consumerProperties) throws Exception {
        this.serviceRegistry = new DefaultServiceRegistry();
        this.serviceRegistry.init(consumerProperties.getRegisterConfig());
        this.connectionManager = new ConnectionManager(createBootstrap(consumerProperties));
        this.inFlightRequestTable = new ConcurrentHashMap<>();
        this.consumerProperties = consumerProperties;
        this.timeoutTimer = new HashedWheelTimer(1, TimeUnit.SECONDS, 64);
    }

    public Bootstrap createBootstrap(ConsumerProperties consumerProperties) {
        Bootstrap bootstrap = new Bootstrap();
        bootstrap.group(new NioEventLoopGroup(consumerProperties.getWorkThreadNum()))
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, consumerProperties.getConnectTimeout())
                .handler(new ChannelInitializer<NioSocketChannel>() {
                    @Override
                    protected void initChannel(NioSocketChannel nioSocketChannel) {
                        nioSocketChannel.pipeline()
                                .addLast(new CWDecoder())
                                .addLast(new RequestEncoder())
                                .addLast(new ConsumerHandler());
                    }
                });
        return bootstrap;
    }

    private LoadBalancer createLoadBalancer() {
        switch (consumerProperties.getLoadBalancePolicy()) {
            case "random":
                return new RandomLoadBalancer();
            case "robin":
                return new RoundRobinLoadBalancer();
            default:
                throw new RPCException("暂未实现该负载均衡策略" + consumerProperties.getLoadBalancePolicy());
        }
    }

    private class ConsumerHandler extends SimpleChannelInboundHandler<Response> {
        @Override
        protected void channelRead0(ChannelHandlerContext channelHandlerContext, Response response) {
            CompletableFuture<Response> requestFuture = inFlightRequestTable.remove(response.getRequestId());
            if (requestFuture == null) {
                log.warn("request id {} 找不到", response.getRequestId());
                return;
            }
            requestFuture.complete(response);
        }

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            log.info("地址 {} 连接了", ctx.channel().remoteAddress());
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            log.info("地址 {} 断开了连接", ctx.channel().remoteAddress());
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("发生了异常", cause);
            ctx.channel().close();
        }
    }

    @SuppressWarnings("unchecked")
    public <I> I createConsumerProxy(Class<I> interfaceClass) {
        return (I) Proxy.newProxyInstance(Thread.currentThread().getContextClassLoader(),
                new Class[]{interfaceClass}, new ConsumerInvocationHandler(interfaceClass, createLoadBalancer(), createRetryPolicy()));
    }

    private RetryPolicy createRetryPolicy() {

        switch (consumerProperties.getRetryPolicy()) {
            case "retrySame":
                return new RetrySem();
            case "failover":
                return new FailOverRetry();
            case "forking":
                return new ForkingRetry();
            default:
                throw new RPCException("暂未实现该重试策略" + consumerProperties.getRetryPolicy());
        }
    }


    public class ConsumerInvocationHandler implements InvocationHandler {

        private final Class<?> interfaceClass;

        private final LoadBalancer loadBalancer;

        private final RetryPolicy retryPolicy;

        public ConsumerInvocationHandler(Class<?> interfaceClass, LoadBalancer loadBalancer, RetryPolicy retryPolicy) {
            this.interfaceClass = interfaceClass;
            this.loadBalancer = loadBalancer;
            this.retryPolicy = retryPolicy;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Exception {
            if (method.getDeclaringClass() == Object.class) {
                return invokeObjectMethod(proxy, method, args);
            }

            long start = System.currentTimeMillis();
            List<ServiceMetadata> serviceMetadata = serviceRegistry.fetchServiceList(interfaceClass.getName());
            if (serviceMetadata.isEmpty()) {
                throw new RPCException(interfaceClass.getName() + " 没有对应的 provider");
            }
            ServiceMetadata metadata = loadBalancer.select(serviceMetadata);

            Request request = buildRequest(method, args);

            Response response;
            try {
                CompletableFuture<Response> requestFuture = callRpc(request, metadata);
                response = requestFuture.get(consumerProperties.getRequestTimeout(), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                long methodMs = consumerProperties.getMethodTimeoutMs() - (System.currentTimeMillis() - start);
                if (methodMs <= 0) {
                    throw new TimeoutException();
                }
                RetryContext context = new RetryContext();
                context.setFailService(metadata);
                context.setServiceMetadataList(serviceMetadata);
                context.setMethodTimeoutMs(methodMs);
                context.setLoadBalancer(loadBalancer);
                context.setRequestTimeoutMs(consumerProperties.getRequestTimeout());
                context.setDoRpcFunction(provider -> callRpc(buildRequest(method, args), provider));
                log.info("超时了,进行重试");
                response = retryPolicy.retry(context);
            }
            return processResponse(response);
        }

        private CompletableFuture<Response> callRpc(Request request, ServiceMetadata provider) {
            CompletableFuture<Response> responseFuture = new CompletableFuture<>();
            Channel channel = connectionManager.getChannel(provider.getHost(), provider.getPort());
            if (channel == null) {
                responseFuture.completeExceptionally(new RPCException("provider 连接失败"));
                return responseFuture;
            }
            inFlightRequestTable.put(request.getRequestId(), responseFuture);

            Timeout timeout = timeoutTimer.newTimeout((t) -> {
                        responseFuture.completeExceptionally(new TimeoutException());
                    }, consumerProperties.getRequestTimeout(),
                    TimeUnit.MILLISECONDS);

            responseFuture.whenComplete((r, e) -> {
                inFlightRequestTable.remove(request.getRequestId());
                timeout.cancel();
            });
            channel.writeAndFlush(request).addListener((f) -> {
                log.info("发送了{}", request.getRequestId());
                if (!f.isSuccess()) {
                    responseFuture.completeExceptionally(f.cause());
                }
            });
            return responseFuture;
        }

        private Object processResponse(Response response) {
            if (response.getCode() == 200) {
                return response.getResult();
            }
            throw new RPCException(response.getMsg());
        }

        private Request buildRequest(Method method, Object[] args) {
            Request request = new Request();
            request.setServiceName(interfaceClass.getName());
            request.setMethodName(method.getName());
            request.setParamsClass(method.getParameterTypes());
            request.setParams(args);
            return request;
        }

        private Object invokeObjectMethod(Object proxy, Method method, Object[] args) {
            return switch (method.getName()) {
                case "toString" -> "CW Proxy Consumer " + interfaceClass.getName();
                case "equals" -> proxy == args[0];
                case "hashCode" -> System.identityHashCode(proxy);
                default -> throw new UnsupportedOperationException(method.getName() + " method not supported");
            };
        }
    }

}
