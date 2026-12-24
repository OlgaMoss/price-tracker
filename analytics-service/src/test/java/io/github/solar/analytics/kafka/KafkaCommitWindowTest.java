package io.github.solar.analytics.kafka;

import io.github.solar.analytics.AnalyticsServiceApplication;
import io.github.solar.analytics.repository.ProductRepository;
import io.github.solar.analytics.service.ObservationIdentity;
import io.github.solar.analytics.service.PriceObservationRegistry;
import io.github.solar.common.dto.ProductPriceMessage;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.io.File;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/** INV-04/13. Дочернюю JVM убивает родитель после фиксации БД, пока listener ещё не вернул управление контейнеру. */
@SpringBootTest(properties = {"analytics.kafka.raw-prices-topic=crash-prices", "spring.kafka.consumer.group-id=crash-it"})
@ActiveProfiles("test")
@Testcontainers
class KafkaCommitWindowTest {

    private static final String TOPIC = "crash-prices";
    private static final String GROUP = "crash-it";
    private static final String JSON = """
            {"externalId":"220","title":"Game","price":100}
            """;
    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.0");
    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired private JdbcTemplate jdbc;
    @Autowired private KafkaListenerEndpointRegistry listeners;
    @Autowired private ProductPriceConsumer listener;
    @MockitoSpyBean private PriceObservationRegistry registry;
    @MockitoSpyBean private ProductRepository products;

    /** Оба процесса работают с одним тестовым брокером. */
    @DynamicPropertySource
    static void broker(DynamicPropertyRegistry properties) {
        properties.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    /** Повтор в той же группе должен пройти регистрацию без повторного входа в бизнес-логику. */
    @Test
    @Timeout(180)
    void shouldRedeliverExactlyOnce_WhenWorkerDiesBeforeOffsetCommit(@TempDir Path dir) throws Exception {
        // Given
        var config = Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers());
        var partition = new TopicPartition(TOPIC, 0);
        try (var admin = Admin.create(config);
             var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            var input = new ProducerRecord<>(TOPIC, 0, "key", JSON);
            input.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC, "fake".getBytes(StandardCharsets.UTF_8))
                    .add(KafkaHeaders.DLT_ORIGINAL_PARTITION, ByteBuffer.allocate(4).putInt(7).array())
                    .add(KafkaHeaders.DLT_ORIGINAL_OFFSET, ByteBuffer.allocate(8).putLong(99).array());
            long offset = producer.send(input).get(10, TimeUnit.SECONDS).offset();
            var signal = dir.resolve("processed");
            var child = startChild(signal);
            List<?> before;
            try {
                await().atMost(Duration.ofSeconds(75)).failFast(() -> !child.isAlive())
                        .until(() -> Files.exists(signal));
                assertThat(jdbc.queryForList("SELECT current_price::text FROM products", String.class)).containsExactly("100.00");
                assertThat(jdbc.queryForList("SELECT price::text FROM price_history", String.class)).containsExactly("100.00");
                assertThat(jdbc.queryForList("SELECT * FROM processed_price_messages")).singleElement()
                        .satisfies(row -> assertThat(row).containsEntry("original_topic", TOPIC)
                                .containsEntry("original_partition", 0).containsEntry("original_offset", offset));
                before = snapshot();
                assertUncommitted(admin, partition, offset);
                // When — процесс не выполняет shutdown hooks и не выходит из success().
                child.destroyForcibly();
                assertThat(child.waitFor(10, TimeUnit.SECONDS)).isTrue();
                assertThat(child.exitValue()).isNotZero();
            } finally {
                if (child.isAlive()) {
                    child.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
                }
            }
            assertUncommitted(admin, partition, offset);
            var replay = new CompletableFuture<Long>();
            listeners.getListenerContainers().forEach(container ->
                    observeReplay((AbstractMessageListenerContainer<?, ?>) container, replay));
            listeners.start();
            try {
                await().atMost(Duration.ofSeconds(80)).untilAsserted(() ->
                        assertThat(admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                                .get(5, TimeUnit.SECONDS)).hasEntrySatisfying(partition, m -> assertThat(m.offset()).isEqualTo(offset + 1)));
            } finally {
                listeners.stop();
            }
            // Then — продвижение offset само по себе не подтверждает повторную доставку.
            assertThat(replay.get(5, TimeUnit.SECONDS)).isEqualTo(offset);
            verify(registry).registerIfNew(eq(new ObservationIdentity.Record(TOPIC, 0, offset)), any(), any());
            verifyNoInteractions(products);
            assertThat(snapshot()).isEqualTo(before);

            // Копия в другом топике без доверенного replay-контекста имеет собственный RECORD.
            var copy = new ConsumerRecord<String, ProductPriceMessage>("copy", 0, offset, "new-key", deserialize(JSON));
            copy.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC, TOPIC.getBytes(StandardCharsets.UTF_8))
                    .add(KafkaHeaders.DLT_ORIGINAL_PARTITION, new byte[4])
                    .add(KafkaHeaders.DLT_ORIGINAL_OFFSET, ByteBuffer.allocate(8).putLong(offset).array());
            listener.listenProductPrices(copy);
            assertThat(jdbc.queryForList("SELECT original_topic FROM processed_price_messages", String.class))
                    .containsExactlyInAnyOrder(TOPIC, "copy");
            assertThat(jdbc.queryForObject("SELECT count(*) FROM price_history", Integer.class)).isOne();
        }
    }

    /** Отличает успешный возврат listener от продвижения offset обработчиком ошибок. */
    private static <K, V> void observeReplay(AbstractMessageListenerContainer<K, V> container, CompletableFuture<Long> replay) {
        container.setRecordInterceptor(new RecordInterceptor<>() {
            @Override
            public ConsumerRecord<K, V> intercept(ConsumerRecord<K, V> record, Consumer<K, V> consumer) {
                return record;
            }

            @Override
            public void success(ConsumerRecord<K, V> record, Consumer<K, V> consumer) {
                replay.complete(record.offset());
            }

            @Override
            public void failure(ConsumerRecord<K, V> record, Exception exception, Consumer<K, V> consumer) {
                replay.completeExceptionally(exception);
            }
        });
    }

    /** Начальной позиции новой группы может соответствовать отсутствие сохранённого offset. */
    private void assertUncommitted(Admin admin, TopicPartition partition, long offset) throws Exception {
        var saved = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(partition);
        if (saved != null) {
            assertThat(saved.offset()).isEqualTo(offset);
        }
    }

    /** Независимая сверка всех полей и версий строк. */
    private List<?> snapshot() {
        return List.of(jdbc.queryForList("SELECT xmin::text, * FROM products"),
                jdbc.queryForList("SELECT xmin::text, * FROM price_history"),
                jdbc.queryForList("SELECT xmin::text, to_jsonb(m)::text FROM processed_price_messages m"));
    }

    /** Как в DatasourceStartupValidationTest, восстанавливает classpath тестового worker Gradle. */
    private Process startChild(Path signal) throws Exception {
        var entries = new ArrayList<String>();
        for (var loader = getClass().getClassLoader(); loader != null; loader = loader.getParent()) {
            if (loader instanceof URLClassLoader urls) {
                for (var url : urls.getURLs()) {
                    entries.add(Path.of(url.toURI()).toString());
                }
            }
        }
        entries.add(System.getProperty("java.class.path"));
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", String.join(File.pathSeparator, entries), Worker.class.getName(), signal.toString());
        var env = builder.environment();
        env.clear();
        env.put("SPRING_DATASOURCE_URL", postgres.getJdbcUrl());
        env.put("SPRING_DATASOURCE_USERNAME", postgres.getUsername());
        env.put("SPRING_DATASOURCE_PASSWORD", postgres.getPassword());
        env.put("SPRING_KAFKA_BOOTSTRAP_SERVERS", kafka.getBootstrapServers());
        return builder.redirectErrorStream(true).redirectOutput(signal.resolveSibling("worker.log").toFile()).start();
    }

    /** Только дочерняя JVM. Стратегия подтверждения Kafka остаётся штатной. */
    public static class Worker {
        /** Устанавливает точку останова после возврата production listener. */
        public static void main(String[] args) {
            var context = new SpringApplicationBuilder(AnalyticsServiceApplication.class).web(WebApplicationType.NONE)
                    .profiles("test").run("--spring.kafka.consumer.group-id=" + GROUP, "--analytics.kafka.raw-prices-topic=" + TOPIC,
                            "--spring.kafka.listener.auto-startup=false");
            var listeners = context.getBean(KafkaListenerEndpointRegistry.class);
            listeners.getListenerContainers().forEach(container ->
                    pauseAfterCommit((AbstractMessageListenerContainer<?, ?>) container, Path.of(args[0])));
            listeners.start();
        }

        /** Сигнал родителю создаётся до управления offset в poll loop. */
        private static <K, V> void pauseAfterCommit(AbstractMessageListenerContainer<K, V> container, Path signal) {
            container.setRecordInterceptor(new RecordInterceptor<>() {
                @Override
                public ConsumerRecord<K, V> intercept(ConsumerRecord<K, V> record, Consumer<K, V> consumer) {
                    return record;
                }

                @Override
                public void success(ConsumerRecord<K, V> record, Consumer<K, V> consumer) {
                    try {
                        Files.createFile(signal);
                        new CountDownLatch(1).await(110, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                }
            });
        }
    }
}
