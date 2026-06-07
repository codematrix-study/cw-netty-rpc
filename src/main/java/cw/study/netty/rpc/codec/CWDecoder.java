package cw.study.netty.rpc.codec;

import com.alibaba.fastjson2.JSONObject;
import com.alibaba.fastjson2.JSONReader;
import cw.study.netty.rpc.messsage.Message;
import cw.study.netty.rpc.messsage.Request;
import cw.study.netty.rpc.messsage.Response;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;

import java.util.Arrays;
import java.util.Objects;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/4 17:09
 */
public class CWDecoder extends LengthFieldBasedFrameDecoder {

    public CWDecoder() {
        super(1024 * 1024, 0, Integer.BYTES, 0, Integer.BYTES);
    }

    @Override
    protected Object decode(ChannelHandlerContext ctx, ByteBuf in) throws Exception {
        ByteBuf frame = (ByteBuf) super.decode(ctx, in);
        if (frame == null) {
            return null;
        }

        try {
            byte[] logic = new byte[Message.MAGIC.length];

            frame.readBytes(logic);
            if (!Arrays.equals(logic, Message.MAGIC)) {
                throw new IllegalArgumentException("魔数不对,协议有问题");
            }

            byte messageType = frame.readByte();
            byte[] body = new byte[frame.readableBytes()];

            frame.readBytes(body);

            if (Objects.equals(Message.MessageType.REQUEST.getCode(), messageType)) {
                return deserializeRequest(body);
            }
            if (Objects.equals(Message.MessageType.RESPONSE.getCode(), messageType)) {
                return deserializeResponse(body);
            }
            throw new IllegalArgumentException("消息类型不支持" + messageType);
        } finally {
            frame.release();
        }


    }

    private Response deserializeResponse(byte[] body) {
        return JSONObject.parseObject(new String(body), Response.class);
    }

    private Request deserializeRequest(byte[] body) {
        return JSONObject.parseObject(new String(body), Request.class, JSONReader.Feature.SupportClassForName);
    }
}
