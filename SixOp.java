import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.core.fs.FileSystem;


public class SixOp {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.disableOperatorChaining(); // so each operator is a separate task
        env.setParallelism(1);

        DataStream<String> source = env
            .fromElements("one", "two", "three", "four")
            .name("Source").slotSharingGroup("op1");

        DataStream<String> op2 = source
            .map(x -> x.toUpperCase())
            .name("UpperCase Operator").slotSharingGroup("op2");

        DataStream<String> op3 = op2
            .filter(x -> x.length() > 3)
            .name("Length Filter").slotSharingGroup("op3");

        DataStream<String> op4 = op3
            .map(x -> "filtered: " + x)
            .name("Prefix Operator").slotSharingGroup("op4");

        DataStream<String> op5 = op4
            .map(x -> x + " | timestamp: " + System.currentTimeMillis())
            .name("Timestamp Annotator").slotSharingGroup("op5");

        DataStream<String> op6 = op5
            .map(x -> "[OUTPUT] " + x)
            .name("Final Formatter").slotSharingGroup("op6");

        op6.writeAsText("average_confidence.txt", FileSystem.WriteMode.OVERWRITE).name("Sink").slotSharingGroup("op6");

        env.execute("Six Operator Flink Job");
    }
}
