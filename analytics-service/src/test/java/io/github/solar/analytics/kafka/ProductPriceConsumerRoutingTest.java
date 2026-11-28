package io.github.solar.analytics.kafka;

import io.github.solar.analytics.service.PriceAnalysisService;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Проверяет регистрацию production-listener через автоконфигурацию Kafka и application.yaml без брокера и БД.
 */
class ProductPriceConsumerRoutingTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withInitializer(new ConfigDataApplicationContextInitializer())
            .withConfiguration(AutoConfigurations.of(
                    PropertyPlaceholderAutoConfiguration.class, KafkaAutoConfiguration.class))
            .withBean(PriceAnalysisService.class, () -> mock(PriceAnalysisService.class))
            .withBean(ProductPriceConsumer.class)
            .withPropertyValues("spring.kafka.listener.auto-startup=false");

    /**
     * Проверяет сохранение прежнего маршрута при чтении значений по умолчанию из YAML.
     */
    @Test
    void shouldUseDefaultRoute_WhenPropertiesAreNotOverridden() {
        // Given — production YAML загружается без переопределения маршрута.
        // When — Spring регистрирует production-listener.
        contextRunner.run(context -> {
            // Then — обычный запуск сохраняет прежние топик и consumer group.
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers())
                    .singleElement().satisfies(container -> {
                        assertThat(container.getContainerProperties().getTopics()).containsExactly("raw-prices");
                        assertThat(container.getGroupId()).isEqualTo("analytics-group");
                    });
        });
    }

    /**
     * Проверяет применение обоих переопределений к фактически зарегистрированному listener.
     */
    @Test
    void shouldUseConfiguredRoute_WhenTopicAndGroupAreOverridden() {
        // Given — переопределяем оба свойства поверх production YAML.
        var configuredRunner = contextRunner.withPropertyValues(
                "analytics.kafka.raw-prices-topic=raw-prices-routing-test",
                "spring.kafka.consumer.group-id=analytics-routing-test");

        // When — Spring регистрирует production-listener.
        configuredRunner.run(context -> {
            // Then — контейнер использует новый топик и группу из ConsumerFactory.
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers())
                    .singleElement().satisfies(container -> {
                        assertThat(container.getContainerProperties().getTopics())
                                .containsExactly("raw-prices-routing-test");
                        assertThat(container.getGroupId()).isEqualTo("analytics-routing-test");
                    });
        });
    }
}
