package cw.study.netty.rpc.register;

import java.util.List;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/8 20:08
 */
public interface ServiceRegistry {

    void init(RegisterConfig config) throws Exception;

    void registerService(ServiceMetadata service);

    List<ServiceMetadata> fetchServiceList(String serviceName) throws Exception;

}
