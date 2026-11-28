package io.github.solar.analytics;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Smoke-тест загрузки контекста Spring Boot для analytics-service.
 */
@SpringBootTest
@ActiveProfiles("test")
@Testcontainers
class AnalyticsServiceApplicationTests {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired
    private KafkaListenerEndpointRegistry listeners;

    /**
     * Проверяет эффективный маршрут listener при загрузке стандартной конфигурации.
     */
    @Test
    void shouldUseDefaultKafkaRoute_WhenRoutingPropertiesAreNotOverridden() {
        // Given — стандартная конфигурация приложения загружена, автозапуск listener выключен.

        // When — получаем listener, зарегистрированный Spring Kafka.
        var containers = listeners.getListenerContainers();

        // Then — обычный запуск сохраняет прежние топик и группу.
        assertThat(containers).singleElement().satisfies(container -> {
            assertThat(container.getContainerProperties().getTopics()).containsExactly("raw-prices");
            assertThat(container.getGroupId()).isEqualTo("analytics-group");
        });
    }
}
