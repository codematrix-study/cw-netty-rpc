package cw.study.netty.rpc.provider;

import cw.study.netty.rpc.api.Add;

import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/5 19:40
 */
public class AddImpl implements Add {

    @Override
    public int add(int a, int b) {
//        Random random = new Random();
//        if (random.nextBoolean()) {
//            LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(4));
//        }
        return a + b;
    }

    @Override
    public int minus(int a, int b) {
        return a - b;
    }

    private int privateAdd(int a, int b) {
        return a - b;
    }

}
