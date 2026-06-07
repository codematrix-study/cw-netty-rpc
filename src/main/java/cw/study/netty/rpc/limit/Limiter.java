package cw.study.netty.rpc.limit;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/12 20:15
 */
public interface Limiter {

    boolean tryAcquire();

    void release();

}
