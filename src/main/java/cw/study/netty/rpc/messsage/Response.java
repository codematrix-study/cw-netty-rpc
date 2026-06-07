package cw.study.netty.rpc.messsage;

import lombok.Data;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/4 17:36
 */
@Data
public class Response {

    private Object result;

    private int code;

    private String msg;

    private int requestId;

    public static Response fail(String msg,int requestId) {
        Response response = new Response();
        response.msg = msg;
        response.code = 400;
        response.requestId = requestId;
        return response;
    }

    public static Response success(Object result,int requestId) {
        Response response = new Response();
        response.result = result;
        response.code = 200;
        response.requestId = requestId;
        return response;
    }

}
