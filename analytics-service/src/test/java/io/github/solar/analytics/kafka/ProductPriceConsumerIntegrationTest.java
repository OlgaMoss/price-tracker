package io.github.solar.analytics.kafka;

import io.github.solar.common.dto.ProductPriceMessage;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Проверяет переопределение Kafka routing при обработке сообщения в полном контексте приложения.
 */
@SpringBootTest(properties = {
        "analytics.kafka.raw-prices-topic=raw-prices-it",
        "spring.kafka.consumer.group-id=analytics-group-it"
})
@ActiveProfiles("test")
@Testcontainers
class ProductPriceConsumerIntegrationTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.0");

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired
    private KafkaTemplate<String, ProductPriceMessage> producer;

    @Autowired
    private KafkaListenerEndpointRegistry listeners;

    @Autowired
    private JdbcTemplate jdbc;

    /**
     * Направляет producer и consumer приложения в тестовый брокер.
     */
    @DynamicPropertySource
    static void configureKafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    /**
     * Проверяет сохранение цены и commit offset на переопределённом маршруте.
     *
     * @throws Exception если брокер не выполнил операцию за отведённое время
     */
    @Test
    void shouldProcessPriceAndCommitOffset_WhenTopicAndGroupAreOverridden() throws Exception {
        // Given
        String topic = "raw-prices-it";
        String group = "analytics-group-it";
        String externalId = "steam-routing-it";
        BigDecimal price = new BigDecimal("19.99");
        ProductPriceMessage message = ProductPriceMessage.builder().externalId(externalId).title("Steam game").price(price)
                .url("https://example.com/game").schemaVersion(2).countryCode("ru").currency("RUB").isFree(false).build();

        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                    .all().get(15, TimeUnit.SECONDS);
            assertThat(listeners.getListenerContainers()).singleElement().satisfies(container -> {
                assertThat(container.getContainerProperties().getTopics()).containsExactly(topic);
                assertThat(container.getGroupId()).isEqualTo(group);
            });

            // When
            try {
                listeners.getListenerContainers().forEach(container -> container.start());
                var record = producer.send(topic, externalId, message)
                        .get(15, TimeUnit.SECONDS).getRecordMetadata();
                var partition = new TopicPartition(record.topic(), record.partition());

                // Then
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    assertThat(jdbc.queryForList("select current_price from products where external_id = ?",
                            BigDecimal.class, externalId)).singleElement()
                            .satisfies(storedPrice -> assertThat(storedPrice).isEqualByComparingTo(price));
                    assertThat(jdbc.queryForList("""
                            select h.price from price_history h
                            join products p on p.id = h.product_id
                            where p.external_id = ?
                            """, BigDecimal.class, externalId)).singleElement()
                            .satisfies(storedPrice -> assertThat(storedPrice).isEqualByComparingTo(price));
                    var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                            .get(5, TimeUnit.SECONDS);
                    assertThat(offsets).hasEntrySatisfying(partition,
                            offset -> assertThat(offset.offset()).isEqualTo(record.offset() + 1));
                });
            } finally {
                listeners.stop();
            }
        }
    }
}
