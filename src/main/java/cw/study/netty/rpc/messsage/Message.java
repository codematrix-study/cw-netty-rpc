package cw.study.netty.rpc.messsage;

import lombok.Data;
import lombok.Getter;

import java.nio.charset.StandardCharsets;

/**
 * @author thisdcw-macAir@gmail.com
 * @date 2026/1/4 16:03
 */
@Data
public class Message {

    public static final byte[] MAGIC = "邓邓".getBytes(StandardCharsets.UTF_8);

    private byte[] magic;

    private byte type;

    private byte[] body;

    @Getter
    public enum MessageType {
        REQUEST(1),
        RESPONSE(2);

        private final byte code;

        MessageType(int code) {
            this.code = (byte) code;
        }

    }

}
