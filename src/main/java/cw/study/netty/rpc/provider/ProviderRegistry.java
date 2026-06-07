package cw.study.netty.rpc.provider;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/5 19:35
 */
public class ProviderRegistry {

    private final Map<String, Invocation<?>> serviceInstanceMap = new ConcurrentHashMap<>();

    public List<String> allServiceName(){
        return new ArrayList<>(serviceInstanceMap.keySet());
    }

    public <I> void register(Class<I> interfaceClass, I serviceInstance) {

        if (!interfaceClass.isInterface()) {
            throw new IllegalArgumentException(interfaceClass.getName() + " is not an interface");
        }

        if (serviceInstanceMap.putIfAbsent(interfaceClass.getName(), new Invocation<>(interfaceClass, serviceInstance)) != null) {
            throw new IllegalArgumentException(interfaceClass.getName() + " is already registered");
        }
    }

    public Invocation<?> findService(String serviceName) {
        return serviceInstanceMap.get(serviceName);
    }

    public static class Invocation<I> {

        final I serviceInstance;

        final Class<I> interfaceClass;

        public Invocation(Class<I> interfaceClass, I serviceInstance) {
            this.serviceInstance = serviceInstance;
            this.interfaceClass = interfaceClass;
        }

        public Object invoke(String methodName, Class<?>[] paramsClass, Object[] params) throws Exception {
            Method invokeMethod = interfaceClass.getDeclaredMethod(methodName, paramsClass);
            return invokeMethod.invoke(serviceInstance, params);
        }

    }

}
