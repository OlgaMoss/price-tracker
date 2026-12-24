package io.github.solar.analytics.kafka;

import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import io.github.solar.analytics.service.PriceAnalysisService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** INV-04. Production listener читает реальные координаты из Kafka, независимый JDBC проверяет ключи. */
@SpringBootTest(properties = "analytics.kafka.raw-prices-topic=identity-it")
@ActiveProfiles("test")
@Testcontainers
class PriceRecordIdentityIntegrationTest {

    private static final String TOPIC = "identity-it";
    private static final String LEGACY = """
            {"externalId":"steam-220","title":"Game","price":100}
            """;
    private static final String V2 = """
            {"externalId":"steam-570","title":"Game","price":100,"schemaVersion":2,
             "countryCode":"us","currency":"USD","isFree":false}
            """;
    private static final String V3 = """
            {"externalId":"steam-730","title":"Game","price":100,"schemaVersion":3,
             "countryCode":"ru","currency":"RUB","isFree":false,"eventId":"%s"}
            """;

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.0");
    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired
    private KafkaListenerEndpointRegistry listeners;
    @Autowired
    private JdbcTemplate jdbc;
    @MockitoSpyBean
    private PriceAnalysisService service;

    /** Направляет все подключения listener только на тестовый брокер. */
    @DynamicPropertySource
    static void broker(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    /** Создаёт топик до запуска любой из независимых consumer groups. */
    @BeforeAll
    static void createTopic() throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 2, (short) 1))).all().get(15, TimeUnit.SECONDS);
        }
    }

    /** Две группы читают те же записи; одинаковый Kafka key не объединяет разные UUID или offsets. */
    @Test
    void shouldUseOriginalCoordinatesOrUuid_WhenAnotherGroupReadsTheSameRecords() throws Exception {
        // Given — все записи намеренно помещены в partition 1, чтобы обнаружить подстановку нуля.
        var config = Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers());
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        try (var admin = Admin.create(config);
             var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            var originals = List.of(send(producer, "steam-220", LEGACY), send(producer, "steam-220", LEGACY),
                    send(producer, "steam-570:us", V2), send(producer, "steam-570:us", V2));
            send(producer, "steam-730:ru", V3.formatted(a));
            send(producer, "steam-730:ru", V3.replace("100", "80").formatted(b));
            var last = send(producer, "changed-transport-key", V3.formatted(a));

            // When — две независимые группы без сохранённых offsets начинают с earliest.
            consume(admin, "identity-first", last);
            var before = snapshot();
            consume(admin, "identity-second", last);

            // Then
            for (var record : originals) {
                verify(service, times(2)).analyzePrice(any(), eq(record.topic()), eq(record.partition()), eq(record.offset()));
            }
            assertAll(() -> assertThat(jdbc.queryForList("""
                            SELECT current_price::text FROM products WHERE external_id='steam-730'
                            """, String.class)).containsExactly("80.00"),
                    () -> assertThat(jdbc.queryForObject("SELECT count(*) FROM price_history", Integer.class)).isEqualTo(4),
                    () -> assertThat(snapshot()).isEqualTo(before),
                    () -> assertIdentities(originals, a, b));
        }
    }

    /** Повреждённый UUID при наличии всех координат не становится допустимым RECORD. */
    @Test
    void shouldRejectMalformedUuid_WhenKafkaCoordinatesExist() throws Exception {
        // Given — отдельный топик не нужен: собственная группа начинает с исходного offset.
        var config = Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers());
        try (var admin = Admin.create(config);
             var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            var invalid = send(producer, "steam-999:ru", V3.formatted("bad-uuid").replace("steam-730", "steam-999"));
            // When
            consume(admin, "identity-invalid", invalid);
            // Then
            assertThat(jdbc.queryForObject("SELECT count(*) FROM products WHERE external_id='steam-999'", Integer.class)).isZero();
            if (hasMarkers()) {
                assertThat(jdbc.queryForObject("""
                        SELECT count(*) FROM processed_price_messages
                        WHERE original_topic=? AND original_partition=? AND original_offset=?
                        """, Integer.class, invalid.topic(), invalid.partition(), invalid.offset())).isZero();
            }
        }
    }

    /** Валидное тело старого формата не позволяет додумать отсутствующую часть ключа. */
    @ParameterizedTest(name = "{0}, topic={2}, partition={3}, offset={4}")
    @MethodSource("missingCoordinates")
    void shouldRejectIncompleteCoordinates_WhenMessageHasNoUuid(String format, String json,
                                                                String topic, Integer partition, Long offset) throws Exception {
        // Given
        var message = deserialize(json);
        var before = snapshot();
        // When
        var failure = catchThrowable(() -> service.analyzePrice(message, topic, partition, offset));
        // Then
        String field = topic == null ? "originalTopic" : partition == null ? "originalPartition" : "originalOffset";
        assertThat(failure).isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                error -> assertThat(error.getField()).isEqualTo(field));
        assertThat(snapshot()).isEqualTo(before);
    }

    /** Kafka не создаёт запись с частичными координатами, поэтому проверяем границу сервиса отдельно. */
    private static Stream<Arguments> missingCoordinates() {
        return Stream.of(LEGACY, V2).flatMap(json -> {
            String format = json.equals(LEGACY) ? "legacy" : "v2";
            return Stream.of(Arguments.of(format, json, null, null, null),
                    Arguments.of(format, json, null, 0, 1L), Arguments.of(format, json, TOPIC, null, 1L),
                    Arguments.of(format, json, TOPIC, 0, null));
        });
    }

    /** Сохраняет присвоенные брокером координаты без повторного построения DTO. */
    private RecordMetadata send(KafkaProducer<String, String> producer, String key, String json) throws Exception {
        return producer.send(new ProducerRecord<>(TOPIC, 1, key, json)).get(15, TimeUnit.SECONDS);
    }

    /** Дожидается подтверждения чтения до заданной границы, не меняя production ack/retry. */
    private void consume(Admin admin, String group, RecordMetadata last) {
        var container = listeners.getListenerContainers().iterator().next();
        container.getContainerProperties().setGroupId(group);
        try {
            container.start();
            await().atMost(Duration.ofSeconds(40)).untilAsserted(() -> {
                var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                assertThat(offsets).hasEntrySatisfying(new TopicPartition(last.topic(), last.partition()),
                        committed -> assertThat(committed.offset()).isEqualTo(last.offset() + 1));
            });
        } finally {
            container.stop();
        }
    }

    /** Обе формы ключа должны присутствовать в точном количестве и без подмены metadata. */
    private void assertIdentities(List<RecordMetadata> originals, UUID a, UUID b) {
        assertThat(hasMarkers()).as("V3 processed_price_messages").isTrue();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_price_messages", Integer.class)).isEqualTo(6);
        assertThat(jdbc.queryForList("""
                SELECT event_id FROM processed_price_messages WHERE original_topic IS NULL
                AND original_partition IS NULL AND original_offset IS NULL
                """, UUID.class)).containsExactlyInAnyOrder(a, b);
        for (var record : originals) {
            assertThat(jdbc.queryForObject("""
                    SELECT count(*) FROM processed_price_messages WHERE event_id IS NULL
                    AND original_topic=? AND original_partition=? AND original_offset=?
                    """, Integer.class, record.topic(), record.partition(), record.offset())).isOne();
        }
    }

    /** Позволяет проверить отказ до появления служебной таблицы V3. */
    private boolean hasMarkers() {
        return jdbc.queryForObject("SELECT to_regclass('processed_price_messages') IS NOT NULL", Boolean.class);
    }

    /** Сравнивает в том числе изменяемые при повторной обработке timestamps. */
    private List<?> snapshot() {
        return List.of(jdbc.queryForList("SELECT * FROM products ORDER BY id"),
                jdbc.queryForList("SELECT * FROM price_history ORDER BY id"),
                hasMarkers() ? jdbc.queryForList("SELECT to_jsonb(m)::text FROM processed_price_messages m ORDER BY 1")
                        : "V3 absent");
    }
}
