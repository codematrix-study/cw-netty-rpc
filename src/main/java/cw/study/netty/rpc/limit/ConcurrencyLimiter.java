package cw.study.netty.rpc.limit;


import java.util.concurrent.Semaphore;

/**
 * @author thisdcw
 * @date 2026年06月07日 21:53
 */
public class ConcurrencyLimiter implements Limiter {

    private final Semaphore semaphore;

    public ConcurrencyLimiter(int limitNum) {
        this.semaphore = new Semaphore(limitNum);
    }

    @Override
    public boolean tryAcquire() {
        return semaphore.tryAcquire();
    }

    @Override
    public void release() {
        semaphore.release();
    }
}
