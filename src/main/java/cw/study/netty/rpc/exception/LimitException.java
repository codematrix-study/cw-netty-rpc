package cw.study.netty.rpc.exception;


/**
 * @author thisdcw
 * @date 2026年06月07日 22:38
 */
public class LimitException extends RPCException{

    public LimitException(String message) {
        super(message);
    }

    @Override
    public boolean retry() {
        return false;
    }
}
