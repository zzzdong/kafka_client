import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.File;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.Properties;

/**
 * Minimal Java consumer used by {@code tests/java_interop.rs} to exercise a
 * mixed Rust + Java consumer group.
 *
 * <p>It deliberately uses the classic consumer group protocol and the Java
 * eager {@code StickyAssignor}, i.e. the exact peer the Rust client claims wire
 * compatibility with (D-03). The test parses the line-oriented stdout:
 *
 * <pre>
 *   JAVA START client=&lt;id&gt; topic=&lt;topic&gt; group=&lt;group&gt;
 *   JAVA ASSIGNED [topic:0,topic:1]
 *   JAVA REVOKED [topic:0,topic:1]
 *   JAVA RECORD topic:partition:offset key=... value=...
 *   JAVA WARN ...
 *   JAVA DONE
 * </pre>
 *
 * <p>Every line is flushed explicitly: stdout is a pipe when spawned from the
 * test, so line buffering cannot be relied upon.
 *
 * <p>Offset handling: {@code enable.auto.commit=false} as required by the test
 * scenario, but the consumer commits its <em>delivered</em> positions after
 * every non-empty poll batch and again in {@code onPartitionsRevoked}. With an
 * eager assignor a rebalance revokes every partition before reassigning; a
 * member that already delivered records and then lost a partition would
 * otherwise make the new owner re-read them from {@code auto.offset.reset=earliest}.
 * Committing delivered positions at those two points is the standard
 * at-least-once hand-off and is what makes "no duplicate, no loss" across a
 * mixed-group rebalance deterministic. It does not change what counts as
 * "consumed": a record is consumed when it is printed as {@code JAVA RECORD}.
 *
 * <p>Arguments:
 * <pre>
 *   InteropConsumer &lt;bootstrap&gt; &lt;topic&gt; &lt;group&gt; &lt;maxSeconds&gt; &lt;stopFile&gt;
 * </pre>
 * The consumer exits gracefully (committing/leaving the group) once
 * {@code stopFile} exists or after {@code maxSeconds}; the test creates the
 * stop file only after it has observed the state it needs, so there is no
 * fixed sleep-based shutdown.
 */
public class InteropConsumer {
    private static void emit(String line) {
        System.out.println(line);
        System.out.flush();
    }

    private static String formatPartitions(Collection<TopicPartition> parts) {
        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (TopicPartition tp : parts) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append(tp.topic()).append(':').append(tp.partition());
        }
        sb.append(']');
        return sb.toString();
    }

    private static boolean stopRequested(String stopFile) {
        if (stopFile == null || stopFile.isEmpty() || "-".equals(stopFile)) {
            return false;
        }
        return new File(stopFile).exists();
    }

    public static void main(String[] args) {
        if (args.length < 5) {
            emit("JAVA ERROR usage: InteropConsumer <bootstrap> <topic> <group> <maxSeconds> <stopFile>");
            System.exit(2);
        }
        String bootstrap = args[0];
        String topic = args[1];
        String group = args[2];
        long maxSeconds = Long.parseLong(args[3]);
        String stopFile = args[4];

        String clientId = "java-interop-" + ProcessHandle.current().pid();
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("group.id", group);
        props.put("group.protocol", "classic");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        props.put("partition.assignment.strategy",
                "org.apache.kafka.clients.consumer.StickyAssignor");
        props.put("client.id", clientId);
        // Short enough heartbeats that the test sees rebalances in well under a
        // second, long enough not to be evicted by a busy broker.
        props.put("session.timeout.ms", "10000");
        props.put("heartbeat.interval.ms", "500");
        props.put("max.poll.records", "500");
        props.put("fetch.min.bytes", "1");
        props.put("fetch.max.wait.ms", "200");
        props.put("request.timeout.ms", "10000");

        emit("JAVA START client=" + clientId + " topic=" + topic + " group=" + group);

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        try {
            consumer.subscribe(Collections.singletonList(topic), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    emit("JAVA REVOKED " + formatPartitions(partitions));
                    // Hand off the delivered positions before the eager
                    // rebalance gives these partitions to another member.
                    try {
                        consumer.commitSync();
                    } catch (Exception e) {
                        emit("JAVA WARN commit on revoke failed: " + e);
                    }
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    emit("JAVA ASSIGNED " + formatPartitions(partitions));
                }
            });

            long deadline = System.currentTimeMillis() + maxSeconds * 1000L;
            while (System.currentTimeMillis() < deadline) {
                if (stopRequested(stopFile)) {
                    emit("JAVA STOP stop file observed");
                    break;
                }
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                if (!records.isEmpty()) {
                    for (ConsumerRecord<String, String> record : records) {
                        emit("JAVA RECORD " + record.topic() + ":" + record.partition() + ":"
                                + record.offset() + " key=" + record.key() + " value=" + record.value());
                    }
                    // Commit only what was actually delivered above.
                    try {
                        consumer.commitSync();
                    } catch (Exception e) {
                        emit("JAVA WARN commit failed: " + e);
                    }
                }
            }
            emit("JAVA DONE");
        } catch (Exception e) {
            emit("JAVA ERROR " + e);
            e.printStackTrace(System.err);
            System.err.flush();
            System.exit(1);
        } finally {
            try {
                consumer.close(Duration.ofSeconds(5));
            } catch (Exception e) {
                emit("JAVA WARN close failed: " + e);
            }
        }
    }
}
