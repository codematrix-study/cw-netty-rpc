package cw.study.netty.rpc.register;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/8 21:21
 */
@Slf4j
public class DefaultServiceRegistry implements ServiceRegistry {

    private ServiceRegistry delegate;

    private final Map<String, List<ServiceMetadata>> cache = new ConcurrentHashMap<>();


    @Override
    public void init(RegisterConfig config) throws Exception {
        this.delegate = createServiceRegister(config);
        this.delegate.init(config);
    }

    @Override
    public void registerService(ServiceMetadata service) {
        log.info("向{} 注册了一个 service {}", delegate.getClass().getSimpleName(), service);
        this.delegate.registerService(service);
    }

    @Override
    public List<ServiceMetadata> fetchServiceList(String serviceName) {
        List<ServiceMetadata> serviceMetadata = null;
        try {
            serviceMetadata = this.delegate.fetchServiceList(serviceName);
            cache.put(serviceName, serviceMetadata);
            return serviceMetadata;
        } catch (Exception e) {
            log.error("{} 注册中心查询 {} 异常", this.delegate.getClass().getSimpleName(), serviceName, e);
            return cache.getOrDefault(serviceName, new ArrayList<>());
        }
    }

    private static ServiceRegistry createServiceRegister(RegisterConfig config) {
        if (config.getRegisterType().equals("zookeeper")) {
            return new ZookeeperServiceRegistry();
        }
        if (config.getRegisterType().equals("regis")) {
            return new RedisServiceRegistry();
        }
        throw new IllegalArgumentException(config.getRegisterType() + " 没有实现");
    }
}
