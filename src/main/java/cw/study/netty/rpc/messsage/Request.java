package cw.study.netty.rpc.messsage;

import lombok.Data;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/4 17:36
 */
@Data
public class Request {

    private static final AtomicInteger REQUEST_COUNTER = new AtomicInteger();

    private int requestId = REQUEST_COUNTER.getAndIncrement();

    private String serviceName;

    private String methodName;

    private Class<?>[] paramsClass;

    private Object[] params;

}
