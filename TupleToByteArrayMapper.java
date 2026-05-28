

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple4;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.util.List;

public class TupleToByteArrayMapper implements MapFunction<Tuple4<Integer, String, List<Integer>, Double>, byte[]> { 

    @Override
    public byte[] map(Tuple4<Integer, String, List<Integer>, Double> tuple) {
        try (ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
             ObjectOutputStream objectOutputStream = new ObjectOutputStream(byteArrayOutputStream)) {

            // Serialize each element of the tuple and write to the ByteArrayOutputStream
            objectOutputStream.writeObject(tuple.f0);
            objectOutputStream.writeObject(tuple.f1);
            objectOutputStream.writeObject(tuple.f2);
            objectOutputStream.writeObject(tuple.f3);

            // Convert the ByteArrayOutputStream to a byte array
            return byteArrayOutputStream.toByteArray();
        } catch (IOException e) {
            e.printStackTrace();
            return null;
        }
    }
}

    

