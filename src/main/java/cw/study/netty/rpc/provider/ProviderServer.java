package cw.study.netty.rpc.provider;

import cw.study.netty.rpc.codec.CWDecoder;
import cw.study.netty.rpc.codec.ResponseEncoder;
import cw.study.netty.rpc.messsage.Request;
import cw.study.netty.rpc.messsage.Response;
import cw.study.netty.rpc.register.DefaultServiceRegistry;
import cw.study.netty.rpc.register.RegisterConfig;
import cw.study.netty.rpc.register.ServiceMetadata;
import cw.study.netty.rpc.register.ServiceRegistry;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import lombok.extern.slf4j.Slf4j;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/4 15:15
 */
@Slf4j
public class ProviderServer {

    private final ProviderRegistry registry = new ProviderRegistry();

    private final ServiceRegistry serviceRegistry;

    private final ProviderProperties providerProperties;

    private EventLoopGroup bossGroup;

    private EventLoopGroup workerGroup;


    public ProviderServer(ProviderProperties properties) {
        this.serviceRegistry = new DefaultServiceRegistry();
        this.providerProperties = properties;
    }

    public <I> void register(Class<I> interfaceClass, I serviceInstance) {
        registry.register(interfaceClass, serviceInstance);
    }

    public void start() {

        bossGroup = new NioEventLoopGroup();
        workerGroup = new NioEventLoopGroup(providerProperties.getWorkThreadNum());

        try {
            serviceRegistry.init(providerProperties.getRegisterConfig());
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(new ChannelInitializer<NioSocketChannel>() {
                        @Override
                        protected void initChannel(NioSocketChannel ch) {
                            ch.pipeline()
                                    .addLast(new CWDecoder())
                                    .addLast(new ResponseEncoder())
                                    .addLast(new ProviderHandler());
                        }
                    });
            bootstrap.bind(providerProperties.getPort()).sync();
            registry.allServiceName()
                    .stream()
                    .map(this::buildServiceMetadata)
                    .toList()
                    .forEach(serviceRegistry::registerService);

        } catch (Exception e) {
            throw new RuntimeException("服务器启动异常 ", e);
        }
    }

    private ServiceMetadata buildServiceMetadata(String serviceName) {
        ServiceMetadata serviceMetadata = new ServiceMetadata();
        serviceMetadata.setHost(providerProperties.getHost());
        serviceMetadata.setPort(providerProperties.getPort());
        serviceMetadata.setServiceName(serviceName);
        return serviceMetadata;
    }

    public class ProviderHandler extends SimpleChannelInboundHandler<Request> {
        @Override
        protected void channelRead0(ChannelHandlerContext channelHandlerContext, Request request) {
            ProviderRegistry.Invocation<?> invocation = registry.findService(request.getServiceName());
            if (invocation == null) {
                Response failResp = Response.fail(String.format("%s 没有对应服务", request.getServiceName()), request.getRequestId());
                channelHandlerContext.writeAndFlush(failResp);
                return;
            }
            try {
                long start = System.currentTimeMillis();
                Object result = invocation.invoke(request.getMethodName(), request.getParamsClass(), request.getParams());
                log.info("requestId {} {} 函数被调用了 {}, 结果是 {} 耗时{} ms", request.getRequestId(), request.getServiceName(),
                        request.getMethodName(),
                        result,
                        System.currentTimeMillis() - start);
                channelHandlerContext.writeAndFlush(Response.success(result, request.getRequestId()));
            } catch (Exception e) {
                Response failResp = Response.fail(String.format("%s 没有对应服务", request.getServiceName()), request.getRequestId());
                channelHandlerContext.writeAndFlush(failResp);
            }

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

    public void stop() {

        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }

    }

}
