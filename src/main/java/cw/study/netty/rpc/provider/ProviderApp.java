package cw.study.netty.rpc.provider;

import cw.study.netty.rpc.api.Add;
import cw.study.netty.rpc.register.RegisterConfig;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/4 18:24
 */
public class ProviderApp {

    public static void main(String[] args) {

        RegisterConfig config = new RegisterConfig();
        config.setRegisterType("zookeeper");
        config.setConnectStr("127.0.0.1:2181");

        ProviderProperties providerProperties = new ProviderProperties();
        providerProperties.setRegisterConfig(config);
        providerProperties.setPort(8887);


        ProviderServer server = new ProviderServer(providerProperties);
        server.register(Add.class, new AddImpl());
        server.start();
    }
}
