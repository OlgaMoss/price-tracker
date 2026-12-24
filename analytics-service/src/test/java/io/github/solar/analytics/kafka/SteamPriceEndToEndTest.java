package io.github.solar.analytics.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.client.SteamApiClient;
import io.github.solar.parser.config.ParserBeanConfig;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.kafka.RawPriceProducer;
import io.github.solar.parser.service.SteamPriceParsingService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Проверяет переход со старого ключа на v3 через HTTP, реальный брокер и PostgreSQL. */
@SpringBootTest
@ActiveProfiles("test")
@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
class SteamPriceEndToEndTest {

    private static final String TOPIC = "raw-prices";
    private static final List<TopicPartition> PARTITIONS =
            List.of(new TopicPartition(TOPIC, 0), new TopicPartition(TOPIC, 1));

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.0");
    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");
    @RegisterExtension
    static WireMockExtension steam = WireMockExtension.newInstance().options(wireMockConfig().dynamicPort()).build();

    @Autowired
    private KafkaTemplate<String, ProductPriceMessage> template;
    @Autowired
    private KafkaListenerEndpointRegistry listeners;
    @Autowired
    private JdbcTemplate jdbc;

    /** Направляет producer и listener в один изолированный брокер. */
    @DynamicPropertySource
    static void configureKafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    /** Проверяет границу backlog, смену ключа, состояние предложений и отказ неполному v2. */
    @Test
    void shouldPreserveOfferHistory_WhenSwitchingFromLegacyToSteamV3(CapturedOutput output) throws Exception {
        // Given — в каждой partition есть старый JSON без заголовков типа и без полей v2.
        Map<String, Object> broker = Map.of("bootstrap.servers", kafka.getBootstrapServers());
        try (var admin = Admin.create(broker);
             var raw = new KafkaProducer<>(broker, new StringSerializer(), new StringSerializer());
             var audit = new KafkaConsumer<>(Map.of("bootstrap.servers", kafka.getBootstrapServers(),
                     "enable.auto.commit", false), new StringDeserializer(), new StringDeserializer())) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 2, (short) 1))).all().get(20, TimeUnit.SECONDS);
            audit.assign(PARTITIONS);
            raw.send(new ProducerRecord<>(TOPIC, 0, "steam-220",
                    """
                    {"externalId":"steam-220","title":"Game","price":120.00}
                    """)).get(15, TimeUnit.SECONDS);
            raw.send(new ProducerRecord<>(TOPIC, 1, "steam-570",
                    """
                    {"externalId":"steam-570","title":"Game","price":0.00}
                    """)).get(15, TimeUnit.SECONDS);
            var boundary = audit.endOffsets(PARTITIONS);
            assertThat(boundary).isEqualTo(Map.of(PARTITIONS.get(0), 1L, PARTITIONS.get(1), 1L));

            // When — разрешаем v3 только после проверки offsets и committed-данных старого формата.
            listeners.start();
            awaitOffsets(admin, boundary);
            assertOffer(220, "ru", "120.00", "RUB", null, 1);
            assertOffer(570, "ru", "0.00", "RUB", null, 1);
            boundary.forEach(audit::seek);
            publish(audit, 220, "ru", "RUB", 10000, false);
            publish(audit, 220, "us", "USD", 999, false);
            publish(audit, 220, "ru", "RUB", 8000, false);
            publish(audit, 220, "ru", "USD", 500, false);
            publish(audit, 220, "ru", "USD", 400, false);
            publish(audit, 220, "ru", "RUB", 7000, false);
            publish(audit, 570, "ru", null, 0, true);
            publish(audit, 730, "us", "USD", 0, false);
            awaitOffsets(admin, audit.endOffsets(PARTITIONS));

            // Then — у ru первая последовательность принадлежит legacy, три следующих явно платные.
            assertOffer(220, "ru", "70.00", "RUB", false, 4);
            assertOffer(220, "us", "9.99", "USD", false, 1);
            assertOffer(570, "ru", "0.00", null, true, 2);
            assertOffer(730, "us", "0.00", "USD", false, 1);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM products", Integer.class)).isEqualTo(4);
            assertThat(history(220, "ru")).containsExactly("120.00/RUB/null/1", "100.00/RUB/false/2",
                    "80.00/RUB/false/2", "5.00/USD/false/3", "4.00/USD/false/3", "70.00/RUB/false/4");
            assertThat(history(220, "us")).containsExactly("9.99/USD/false/1");
            assertThat(history(570, "ru")).containsExactly("0.00/RUB/null/1", "0.00/null/true/2");
            assertThat(history(730, "us")).containsExactly("0.00/USD/false/1");
            assertThat(output.getAll().lines().filter(line -> line.contains("Цена упала:")).toList())
                    .satisfiesExactly(line -> assertThat(line).contains("currency=RUB, oldPrice=100.00, newPrice=80.00"),
                            line -> assertThat(line).contains("currency=USD, oldPrice=5.00, newPrice=4.00"));
            verifyRejection(raw, admin, audit, output);
        } finally {
            listeners.stop();
        }
    }

    private void publish(KafkaConsumer<String, String> audit, int id, String country, String currency,
                         int cents, boolean free) throws Exception {
        steam.resetAll();
        String overview = free ? "" : """
                ,"price_overview":{"final":%d,"currency":"%s"}
                """.formatted(cents, currency);
        steam.stubFor(get(urlPathEqualTo("/api/appdetails")).willReturn(okJson("""
                {"%d":{"success":true,"data":{"steam_appid":%d,"name":"Game","is_free":%s%s}}}
                """.formatted(id, id, free, overview))));
        var properties = new SteamParserProperties();
        properties.setAppIds(List.of(id));
        properties.setApiBaseUrl(steam.baseUrl() + "/api/appdetails");
        properties.setCountryCode(country);
        var config = new ParserBeanConfig();
        var client = new SteamApiClient(config.steamHttpRetryExecutor(config.steamRestClient(properties), properties),
                config.objectMapper(), properties);
        var parser = new SteamPriceParsingService(client, new RawPriceProducer(template, properties), properties);
        assertThat(parser.parseAndPublishAll().getPublished()).isOne();
        steam.verify(1, getRequestedFor(urlPathEqualTo("/api/appdetails"))
                .withQueryParam("appids", equalTo(String.valueOf(id))).withQueryParam("cc", equalTo(country)));

        var records = audit.poll(Duration.ofSeconds(15));
        assertThat(records.count()).isOne();
        var record = records.iterator().next();
        assertThat(record.key()).isEqualTo("steam-" + id + ":" + country);
        var json = new ObjectMapper().readTree(record.value());
        assertThat(json.required("schemaVersion").intValue()).isEqualTo(3);
        assertThat(json.required("countryCode").textValue()).isEqualTo(country);
        assertThat(json.required("currency").textValue()).isEqualTo(currency);
        assertThat(json.required("isFree").isBoolean()).isTrue();
        assertThat(json.required("isFree").booleanValue()).isEqualTo(free);
        assertThat(json.required("price").decimalValue()).isEqualByComparingTo(BigDecimal.valueOf(cents, 2));
    }

    private void verifyRejection(KafkaProducer<String, String> raw, Admin admin,
                                 KafkaConsumer<String, String> audit, CapturedOutput output) throws Exception {
        var products = jdbc.queryForList("SELECT * FROM products ORDER BY id");
        var history = jdbc.queryForList("SELECT * FROM price_history ORDER BY id");
        raw.send(new ProducerRecord<>(TOPIC, "steam-220:ru", """
                {"externalId":"steam-220","title":"Game","price":1,"schemaVersion":2,"countryCode":"ru","isFree":false}
                """)).get(15, TimeUnit.SECONDS);
        awaitOffsets(admin, audit.endOffsets(PARTITIONS));
        assertThat(output.getAll()).contains("Некорректное сообщение из Kafka: externalId=steam-220, field=currency");
        assertThat(jdbc.queryForList("SELECT * FROM products ORDER BY id")).isEqualTo(products);
        assertThat(jdbc.queryForList("SELECT * FROM price_history ORDER BY id")).isEqualTo(history);
    }

    private void awaitOffsets(Admin admin, Map<TopicPartition, Long> boundary) {
        await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
            var committed = admin.listConsumerGroupOffsets("analytics-group").partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS);
            boundary.forEach((partition, end) -> assertThat(committed).hasEntrySatisfying(partition,
                    offset -> assertThat(offset.offset()).isEqualTo(end)));
        });
    }

    private void assertOffer(int id, String country, String price, String currency, Boolean free, long sequence) {
        assertThat(jdbc.queryForMap("SELECT * FROM products WHERE external_id=? AND country_code=?", "steam-" + id, country))
                .containsEntry("current_price", new BigDecimal(price)).containsEntry("current_currency", currency)
                .containsEntry("current_is_free", free).containsEntry("currency_sequence", sequence);
    }

    private List<String> history(int id, String country) {
        return jdbc.query("""
                SELECT h.* FROM price_history h JOIN products p ON p.id=h.product_id
                WHERE p.external_id=? AND p.country_code=? ORDER BY h.id
                """, (row, index) -> "%s/%s/%s/%s".formatted(row.getBigDecimal("price"), row.getString("currency"),
                row.getObject("is_free"), row.getLong("currency_sequence")), "steam-" + id, country);
    }
}
