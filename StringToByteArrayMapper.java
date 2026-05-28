

import org.apache.flink.api.common.functions.MapFunction;

public class StringToByteArrayMapper implements MapFunction<String, byte[]> {
    @Override
    public byte[] map(String value) throws Exception {
        // Perform the conversion from String to byte[]
        return value.getBytes();
    }
}