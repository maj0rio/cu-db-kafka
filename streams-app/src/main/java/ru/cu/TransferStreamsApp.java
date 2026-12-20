package ru.cu;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Сервис переводов между счетами на Kafka Streams – заготовка домашней работы по неделям 13–14.
 * <p/>
 * Параметры передаются переменными окружения (их задаёт сервис streams в compose.yaml):
 *   BOOTSTRAP      адреса брокеров
 *   INPUT_TOPIC    входной топик, по умолчанию transfers
 *   OUTPUT_PREFIX  префикс выходных топиков: <префикс>.ledger, <префикс>.balances, <префикс>.duplicates
 *   GUARANTEE      at_least_once или exactly_once
 * <p/>
 * Сборка: mvn package, результат – target/transfers-streams.jar.
 */
public class TransferStreamsApp {

    record Config(String bootstrap, String inputTopic, String outputPrefix, String guarantee) {

        static Config fromEnv() {
            return new Config(
                env("BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
                env("INPUT_TOPIC", "transfers"),
                env("OUTPUT_PREFIX", null),
                env("GUARANTEE", "exactly_once")
            );
        }

        String ledgerTopic() { return outputPrefix + ".ledger"; }
        String balancesTopic() { return outputPrefix + ".balances"; }
        String duplicatesTopic() { return outputPrefix + ".duplicates"; }

        private static String env(String name, String defaultValue) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) {
                if (defaultValue == null) {
                    throw new IllegalArgumentException("Не задана переменная окружения " + name);
                }
                return defaultValue;
            }
            return value;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Config config = Config.fromEnv();
        Topology topology = buildTopology(config);
        if (args.length == 1 && args[0].equals("--describe")) {
            System.out.println(topology.describe());
            return;
        }
        System.out.println("Запуск: " + config);
        KafkaStreams streams = new KafkaStreams(topology, streamsProperties(config));
        streams.setStateListener((newState, oldState) ->
                System.out.println("Состояние приложения: " + oldState + " -> " + newState));
        streams.setGlobalStateRestoreListener(new StateRestoreListener() {
            @Override
            public void onRestoreStart(TopicPartition partition, String store, long startOffset, long endOffset) {
                System.out.printf("Восстановление %s из %s: оффсеты %d..%d%n", store, partition, startOffset, endOffset);
            }

            @Override
            public void onBatchRestored(TopicPartition partition, String store, long batchEndOffset, long numRestored) {
            }

            @Override
            public void onRestoreEnd(TopicPartition partition, String store, long totalRestored) {
                System.out.printf("Восстановление %s из %s завершено: %d записей%n", store, partition, totalRestored);
            }
        });

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(30));
            stopped.countDown();
        }));
        streams.start();
        stopped.await();
    }

    static Properties streamsProperties(Config config) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "transfers-" + config.outputPrefix());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap());
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, switch (config.guarantee()) {
            case "exactly_once" -> StreamsConfig.EXACTLY_ONCE_V2;
            case "at_least_once" -> StreamsConfig.AT_LEAST_ONCE;
            default -> throw new IllegalArgumentException("Неизвестный GUARANTEE: " + config.guarantee());
        });
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.topicPrefix("min.insync.replicas"), "2");
        return props;
    }

    private static final String SEEN = "processed-transfers";
    private static final Duration WINDOW = Duration.ofSeconds(31);
    private static final Duration RETENTION = Duration.ofSeconds(60);

    record CheckedTransfer(String value, boolean duplicate) {}

    static final class Deduplicator implements FixedKeyProcessor<String, String, CheckedTransfer> {
        private FixedKeyProcessorContext<String, CheckedTransfer> context;
        private WindowStore<String, Boolean> seen;

        @Override
        public void init(FixedKeyProcessorContext<String, CheckedTransfer> context) {
            this.context = context;
            seen = context.getStateStore(SEEN);
        }

        @Override
        public void process(FixedKeyRecord<String, String> record) {
            // Отсчитываем окно от времени отправки, даже если обработка долго стояла.
            long time = record.timestamp();
            long from = Math.max(0L, time - WINDOW.toMillis());
            boolean duplicate;
            try (var matches = seen.fetch(record.key(), Instant.ofEpochMilli(from), Instant.ofEpochMilli(time))) {
                duplicate = matches.hasNext();
            }
            if (!duplicate) {
                seen.put(record.key(), true, time);
            }
            context.forward(record.withValue(new CheckedTransfer(record.value(), duplicate)));
        }
    }

    static Topology buildTopology(Config config) {
        StreamsBuilder builder = new StreamsBuilder();
        builder.addStateStore(Stores.windowStoreBuilder(
                Stores.persistentWindowStore(SEEN, RETENTION, WINDOW, false),
                Serdes.String(), Serdes.Boolean()));

        KStream<String, CheckedTransfer> checked = builder
                .stream(config.inputTopic(), Consumed.with(Serdes.String(), Serdes.String()))
                .processValues(Deduplicator::new, SEEN);

        checked.filter((id, transfer) -> transfer.duplicate())
                .mapValues(CheckedTransfer::value)
                .to(config.duplicatesTopic(), Produced.with(Serdes.String(), Serdes.String()));

        checked.filterNot((id, transfer) -> transfer.duplicate())
                .flatMap((id, transfer) -> {
                    String[] fields = transfer.value().split(" ");
                    return List.of(
                            KeyValue.pair(fields[0], id + " -" + fields[2]),
                            KeyValue.pair(fields[1], id + " +" + fields[2]));
                })
                .to(config.ledgerTopic(), Produced.with(Serdes.String(), Serdes.String()));

        // Через ledger все проводки одного счёта попадают в одну партицию.
        builder.stream(config.ledgerTopic(), Consumed.with(Serdes.String(), Serdes.String()))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .aggregate(() -> 0L,
                        (account, posting, balance) -> balance + Long.parseLong(posting.substring(posting.indexOf(' ') + 1)),
                        Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("account-balances")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Long())
                                .withCachingDisabled())
                .toStream()
                .mapValues(balance -> balance.toString())
                .to(config.balancesTopic(), Produced.with(Serdes.String(), Serdes.String()));
        return builder.build();
    }
}
