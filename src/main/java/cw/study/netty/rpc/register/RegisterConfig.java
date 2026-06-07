package cw.study.netty.rpc.register;

import lombok.Data;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/8 20:49
 */
@Data
public class RegisterConfig {

    private String registerType = "zookeeper";

    private String connectStr = "127.0.0.1:2181";

}
