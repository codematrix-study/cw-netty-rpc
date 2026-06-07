package cw.study.netty.rpc.register;

import lombok.Data;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/8 20:11
 */
@Data
public class ServiceMetadata {

    private String host;

    private int port;

    private String serviceName;

}
