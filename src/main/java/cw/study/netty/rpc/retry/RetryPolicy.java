package cw.study.netty.rpc.retry;

import cw.study.netty.rpc.messsage.Response;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/9 20:57
 */
public interface RetryPolicy {

    Response retry(RetryContext context) throws Exception;
}
