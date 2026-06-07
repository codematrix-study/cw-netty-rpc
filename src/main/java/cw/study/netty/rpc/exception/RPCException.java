package cw.study.netty.rpc.exception;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/5 21:44
 */
public class RPCException extends RuntimeException {

    public RPCException(String message) {
        super(message);
    }

    public boolean retry() {
        return true;
    }


}
