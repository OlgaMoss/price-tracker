package io.github.solar.analytics.kafka;

import io.github.solar.analytics.AnalyticsServiceApplication;
import io.github.solar.analytics.service.PriceAnalysisService;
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
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.RecordInterceptor;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** INV-13. Управляемый перезапуск приложения с сохранением PostgreSQL и журнала Kafka. */
@Testcontainers
class PriceReplayRestartIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");
    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.0");

    private static final String TOPIC = "restart-prices";
    private static final String EVENT = """
            {"schemaVersion":3,"eventId":"00000000-0000-4000-8000-000000000001",
             "externalId":"220","countryCode":"ru","currency":"RUB","isFree":false,"price":100,"title":"Game"}
            """;
    private static final String RECORD = """
            {"externalId":"570","price":100,"title":"Legacy"}
            """;

    /** Сначала повторяет только A, затем заново читает A и B через настоящий listener в другой группе. */
    @Test
    @Timeout(150)
    void shouldPreserveEventAndRecord_WhenRestartedGroupReplaysLog() throws Exception {
        // Given — обе пары A → B находятся в одной партиции, исходные offset назначает брокер.
        var jdbc = new JdbcTemplate(new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
        var config = Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers());
        try (var admin = Admin.create(config);
             var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            var a = send(producer, EVENT);
            var legacy = send(producer, RECORD);
            send(producer, EVENT.replace("000000000001", "000000000002").replace("100", "80"));
            long end = send(producer, RECORD.replace("100", "80")) + 1;
            List<?> committed;
            var first = application("restart-first");
            try (first) {
                consume(first, admin, "restart-first", end);
                assertThat(jdbc.queryForList("SELECT current_price::text FROM products", String.class))
                        .containsExactly("80.00", "80.00");
                assertThat(jdbc.queryForObject("SELECT count(*) FROM price_history", Integer.class)).isEqualTo(4);
                assertThat(jdbc.queryForObject("SELECT count(event_id) FROM processed_price_messages", Integer.class)).isEqualTo(2);
                assertThat(jdbc.queryForObject("""
                        SELECT count(*) FROM processed_price_messages WHERE original_topic=? AND original_partition=0
                        """, Integer.class, TOPIC)).isEqualTo(2);
                committed = snapshot(jdbc);
            }
            assertThat(first.isActive()).isFalse();
            // When — новый контекст сначала получает старую цену отдельно от последующего B.
            try (var second = application("restart-second")) {
                var service = second.getBean(PriceAnalysisService.class);
                service.analyzePrice(deserialize(EVENT), TOPIC, 0, a);
                assertThat(snapshot(jdbc)).isEqualTo(committed);
                service.analyzePrice(deserialize(RECORD), TOPIC, 0, legacy);
                assertThat(snapshot(jdbc)).isEqualTo(committed);
                consume(second, admin, "restart-second", end);
            }
            // Then — сверяем также идентификаторы, физические версии строк и время регистрации.
            assertThat(snapshot(jdbc)).isEqualTo(committed);
        }
    }

    /** Только контейнеры теста, без кэша контекстов Spring Test. */
    private ConfigurableApplicationContext application(String group) {
        return new SpringApplicationBuilder(AnalyticsServiceApplication.class).web(WebApplicationType.NONE)
                .profiles("test").run("--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                        "--spring.kafka.consumer.group-id=" + group, "--spring.kafka.listener.auto-startup=false",
                        "--analytics.kafka.raw-prices-topic=" + TOPIC);
    }

    /** Отправляет исходный JSON без type headers. */
    private long send(KafkaProducer<String, String> producer, String json) throws Exception {
        return producer.send(new ProducerRecord<>(TOPIC, 0, "transport", json)).get(10, TimeUnit.SECONDS).offset();
    }

    /** Подтверждает продвижение конкретной группы по исходной партиции. */
    private void consume(ConfigurableApplicationContext context, Admin admin, String group, long end) {
        var listeners = context.getBean(KafkaListenerEndpointRegistry.class);
        var successes = new CopyOnWriteArrayList<Long>();
        var failures = new CopyOnWriteArrayList<Exception>();
        listeners.getListenerContainers().forEach(container -> {
            observe((AbstractMessageListenerContainer<?, ?>) container, successes, failures);
            container.start();
        });
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
            assertThat(offsets).hasEntrySatisfying(new TopicPartition(TOPIC, 0),
                    committed -> assertThat(committed.offset()).isEqualTo(end));
        });
        assertThat(failures).isEmpty();
        assertThat(successes).containsExactly(0L, 1L, 2L, 3L);
    }

    /** Продвижение offset после recovery не доказывает успешный возврат listener. */
    private <K, V> void observe(AbstractMessageListenerContainer<K, V> container,
                                List<Long> successes, List<Exception> failures) {
        container.setRecordInterceptor(new RecordInterceptor<>() {
            @Override
            public ConsumerRecord<K, V> intercept(ConsumerRecord<K, V> record, Consumer<K, V> consumer) {
                return record;
            }

            @Override
            public void success(ConsumerRecord<K, V> record, Consumer<K, V> consumer) {
                successes.add(record.offset());
            }

            @Override
            public void failure(ConsumerRecord<K, V> record, Exception exception, Consumer<K, V> consumer) {
                failures.add(exception);
            }
        });
    }

    /** Читает все три набора через подключения вне приложения. */
    private List<?> snapshot(JdbcTemplate jdbc) {
        return List.of(jdbc.queryForList("SELECT xmin::text, * FROM products ORDER BY id"),
                jdbc.queryForList("SELECT xmin::text, * FROM price_history ORDER BY id"),
                jdbc.queryForList("SELECT xmin::text, to_jsonb(m)::text FROM processed_price_messages m ORDER BY 2"));
    }
}
