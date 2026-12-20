package ru.cu;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TransferStreamsAppTest {
    @TempDir Path temp;
    private TopologyTestDriver driver;
    private TestInputTopic<String, String> input;
    private TestOutputTopic<String, String> ledger, balances, duplicates;

    @BeforeEach
    void start() {
        var config = new TransferStreamsApp.Config("localhost:9092", "transfers", "test", "exactly_once");
        var props = TransferStreamsApp.streamsProperties(config);
        props.put(StreamsConfig.STATE_DIR_CONFIG, temp.toString());
        driver = new TopologyTestDriver(TransferStreamsApp.buildTopology(config), props);
        input = driver.createInputTopic(config.inputTopic(), Serdes.String().serializer(), Serdes.String().serializer());
        ledger = output(config.ledgerTopic());
        balances = output(config.balancesTopic());
        duplicates = output(config.duplicatesTopic());
    }

    private TestOutputTopic<String, String> output(String name) {
        return driver.createOutputTopic(name, Serdes.String().deserializer(), Serdes.String().deserializer());
    }

    @AfterEach
    void stop() {
        if (driver != null) driver.close();
    }

    @Test
    void duplicatesDoNotExtendWindowOrChangeBalances() {
        String value = "a001 a002 7";
        input.pipeInput("tx-1", value, 0L);
        driver.advanceWallClockTime(Duration.ofMinutes(5));
        input.pipeInput("tx-1", value, 30_000L);
        input.pipeInput("tx-1", value, 31_000L);
        assertEquals(List.of(KeyValue.pair("tx-1", value), KeyValue.pair("tx-1", value)),
                duplicates.readKeyValuesToList());
        assertEquals(List.of(KeyValue.pair("a001", "tx-1 -7"), KeyValue.pair("a002", "tx-1 +7")),
                ledger.readKeyValuesToList());
        assertEquals(List.of(KeyValue.pair("a001", "-7"), KeyValue.pair("a002", "7")),
                balances.readKeyValuesToList());

        input.pipeInput("tx-1", value, 32_000L);
        assertTrue(duplicates.isEmpty());
        assertEquals(2, ledger.getQueueSize());
        assertEquals(List.of(KeyValue.pair("a001", "-14"), KeyValue.pair("a002", "14")),
                balances.readKeyValuesToList());
    }

    @Test
    void everyPostingUpdatesItsAccountEvenAtSameTimestamp() {
        input.pipeInput("tx-1", "cash a001 100", 1000L);
        input.pipeInput("tx-2", "a001 a002 25", 1000L);
        input.pipeInput("tx-3", "a002 a001 10", 1000L);
        assertEquals(List.of(
                KeyValue.pair("cash", "-100"), KeyValue.pair("a001", "100"),
                KeyValue.pair("a001", "75"), KeyValue.pair("a002", "25"),
                KeyValue.pair("a002", "15"), KeyValue.pair("a001", "85")),
                balances.readKeyValuesToList());
        assertTrue(duplicates.isEmpty());
    }

    @Test
    void fullDatasetMatchesHomeworkChecker() throws Exception {
        Path root = Path.of("..").toAbsolutePath().normalize();
        Path records = temp.resolve("input.txt");
        var generator = new ProcessBuilder("sh", root.resolve("generate.sh").toString(), "--print")
                .redirectOutput(records.toFile()).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        assertEquals(0, generator.waitFor());
        long timestamp = 0;
        for (String line : Files.readAllLines(records)) {
            int separator = line.indexOf('|');
            input.pipeInput(line.substring(0, separator), line.substring(separator + 1), timestamp);
            timestamp += 20; // 50 записей в секунду
        }
        assertEquals(16_000, ledger.getQueueSize());
        assertEquals(16_000, balances.getQueueSize());
        assertEquals(949, duplicates.getQueueSize());

        Path out = Files.createDirectories(temp.resolve("results/test"));
        dump(ledger, out.resolve("ledger.txt"));
        dump(balances, out.resolve("balances.txt"));
        dump(duplicates, out.resolve("duplicates.txt"));
        // TestDriver не моделирует отменённые транзакции.
        Files.createFile(out.resolve("meta.txt"));
        var checker = new ProcessBuilder("sh", root.resolve("check.sh").toString(), "test", "--offline")
                .directory(temp.toFile()).redirectErrorStream(true).start();
        String report = new String(checker.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        System.out.println(report);
        assertEquals(0, checker.waitFor(), report);
    }

    private static void dump(TestOutputTopic<String, String> topic, Path path) throws IOException {
        try (var writer = Files.newBufferedWriter(path)) {
            while (!topic.isEmpty()) {
                var record = topic.readKeyValue();
                writer.write(record.key + "\t" + record.value + "\n");
            }
        }
    }
}
