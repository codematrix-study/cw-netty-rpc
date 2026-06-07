package cw.study.netty.rpc.consumer;

import cw.study.netty.rpc.api.Add;
import cw.study.netty.rpc.register.RegisterConfig;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/4 18:18
 */
public class ConsumerApp {

    public static void main(String[] args) throws Exception {
        RegisterConfig config = new RegisterConfig();
        config.setRegisterType("zookeeper");
        config.setConnectStr("127.0.0.1:2181");

        ConsumerProperties properties = new ConsumerProperties();
        properties.setRegisterConfig(config);

        ConsumerProxyFactory proxyFactory = new ConsumerProxyFactory(properties);
        Add consumer = proxyFactory.createConsumerProxy(Add.class);
        while (true) {
            try {
                System.out.println(consumer.add(11, 4));
            } catch (Exception e) {
                e.printStackTrace();
            }
            Thread.sleep(1000);
        }
    }


}
