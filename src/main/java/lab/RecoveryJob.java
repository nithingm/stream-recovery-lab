package lab;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

/** A payment event is encoded as eventId,amountCents,enqueueEpochMillis. */
public final class RecoveryJob {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(4000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(60000);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(4);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(12, Time.seconds(2)));
        var source = KafkaSource.<String>builder()
            .setBootstrapServers("broker:9092").setTopics("payments")
            .setGroupId("ledger").setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka payments").uid("payments")
            .keyBy(s -> Long.parseLong(s.split(",", 2)[0]))
            .map(new Remember()).name("Check event identity").uid("event-state")
            .addSink(new Ledger()).name("Atomic ledger update").uid("ledger");
        env.execute("Stream recovery lab");
    }

    /** State detects repeat IDs. PostgreSQL still guards replay after a rollback. */
    public static final class Remember extends RichMapFunction<String, String> {
        private transient ValueState<Long> amount;
        @Override public void open(Configuration config) {
            amount = getRuntimeContext().getState(new ValueStateDescriptor<>("amount", Long.class));
        }
        @Override public String map(String line) throws Exception {
            String[] fields = line.split(",", -1);
            if (fields.length != 3) throw new IllegalArgumentException("Invalid payment");
            long cents = Long.parseLong(fields[1]);
            Long old = amount.value();
            if (old != null && old != cents) throw new IllegalArgumentException("Conflicting event ID");
            if (old == null) amount.update(cents);
            return line + "," + (old != null);
        }
    }

    public static final class Ledger extends RichSinkFunction<String> {
        private transient Connection db;
        private transient PreparedStatement apply;
        @Override public void open(Configuration config) throws Exception {
            Class.forName("org.postgresql.Driver");
            db = DriverManager.getConnection("jdbc:postgresql://db:5432/lab", "demo", "demo");
            db.setAutoCommit(true);
            apply = db.prepareStatement("select post_payment(?, ?, ?, ?)");
        }
        @Override public void invoke(String line, Context context) throws Exception {
            String[] f = line.split(",");
            apply.setLong(1, Long.parseLong(f[0]));
            apply.setLong(2, Long.parseLong(f[1]));
            apply.setLong(3, Long.parseLong(f[2]));
            apply.setBoolean(4, Boolean.parseBoolean(f[3]));
            boolean pause;
            try (ResultSet result = apply.executeQuery()) {
                result.next();
                pause = result.getBoolean(1);
            }
            // Test-only, one-shot barrier. Commit is visible but the next checkpoint
            // cannot complete while the controller kills the worker.
            if (pause) Thread.sleep(90000);
        }
        @Override public void close() throws Exception {
            if (db != null) db.close();
        }
    }
}
