package cw.study.netty.rpc.provider;

import cw.study.netty.rpc.register.RegisterConfig;
import lombok.Data;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/9 20:15
 */
@Data
public class ProviderProperties {

    private String host = "127.0.0.1";

    private int port = 8888;

    private Integer workThreadNum =4;

    private RegisterConfig registerConfig = new RegisterConfig();

}
