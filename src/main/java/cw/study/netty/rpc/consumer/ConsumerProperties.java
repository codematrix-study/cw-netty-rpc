package cw.study.netty.rpc.consumer;

import cw.study.netty.rpc.register.RegisterConfig;
import lombok.Data;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/9 20:08
 */
@Data
public class ConsumerProperties {

    private Integer workThreadNum = 4;

    private Integer connectTimeout = 3000;

    private Integer requestTimeout = 3000;

    private Integer methodTimeoutMs = 3000;

    private String loadBalancePolicy = "robin";

    private String retryPolicy = "forking";

    private int rpcPerSecond = 10;

    private int rpcPerChannel = 5;

    private RegisterConfig registerConfig = new RegisterConfig();

}
