package cw.study.netty.rpc.retry;

import cw.study.netty.rpc.exception.RPCException;
import cw.study.netty.rpc.messsage.Response;
import lombok.extern.slf4j.Slf4j;

import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/9 21:35
 */
@Slf4j
public class RetrySem implements RetryPolicy {

    final int retryMax = 3;

    final Random random = new Random();

    @Override
    public Response retry(RetryContext context) throws Exception {

        long startTime = System.currentTimeMillis();

        int retryCount = 0;
        while (retryCount < retryMax) {
            retryCount++;
            long nextDelay = nextDelay(retryCount);
            if (nextDelay >= 1000) {
                nextDelay = 1000;
            }

            long methodTimeout = context.getMethodTimeoutMs() - (System.currentTimeMillis() - startTime);
            if (methodTimeout <= 0 || nextDelay >= methodTimeout) {
                throw new TimeoutException();
            }
            Thread.sleep(nextDelay);
            try {
                log.info("开始重试");
                CompletableFuture<Response> future = context.doRpc(context.getFailService());

                return future.get(Math.min(methodTimeout, context.getMethodTimeoutMs()), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                log.error("重试发生错误", e);
            }
        }
        throw new RPCException("重试失败");
    }

    private long nextDelay(int retryCount) {
        return 100L * (1L << retryCount) + random.nextInt(0, 50);
    }


}
