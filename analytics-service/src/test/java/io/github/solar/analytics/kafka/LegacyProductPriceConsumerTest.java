package io.github.solar.analytics.kafka;

import io.github.solar.analytics.entity.Product;
import io.github.solar.analytics.repository.ProductRepository;
import io.github.solar.analytics.repository.PriceHistoryRepository;
import io.github.solar.analytics.service.PriceAnalysisService;
import io.github.solar.analytics.service.PriceObservationRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verifyNoInteractions;

/** Проверяет legacy defaults на границе consumer без подключения к БД и без подмены бесплатности. */
class LegacyProductPriceConsumerTest {

    /** Проверяет отказ неполному v2 до обращения к репозиториям и сохранение типа ошибки listener. */
    @Test
    void shouldRejectWithoutRepositoryCalls_WhenVersionTwoHasNoFreeFlag() {
        // Given — новый формат нельзя исправить legacy defaults.
        var message = deserialize("{\"externalId\":\"steam-220\",\"title\":\"Half-Life 2\",\"price\":0.00,"
                + "\"schemaVersion\":2,\"countryCode\":\"ru\",\"currency\":\"RUB\"}");
        var products = mock(ProductRepository.class);
        var history = mock(PriceHistoryRepository.class);
        var registry = mock(PriceObservationRegistry.class);
        var consumer = new ProductPriceConsumer(new PriceAnalysisService(products, history, registry));
        // When
        Throwable failure = catchThrowable(() -> consumer.listenProductPrices(new ConsumerRecord<>("raw", 2, 17L, "key", message)));
        // Then
        org.junit.jupiter.api.Assertions.assertAll(
                () -> assertThat(failure).isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                        error -> assertThat(error.getField()).isEqualTo("isFree")),
                () -> verifyNoInteractions(registry, products, history));
    }

    /** Проверяет старый JSON, включая нулевую цену, до передачи сущности в репозиторий. */
    @ParameterizedTest
    @ValueSource(strings = {"0.00", "12.340"})
    void shouldApplyRuRubAndUnknownFree_WhenAllNewFieldsAreAbsent(String price) {
        // Given — literal старого четырёхполевого контракта, а не сериализация нового DTO.
        var message = deserialize("{\"externalId\":\"steam-220\",\"title\":\"Half-Life 2\",\"price\":"
                + price + ",\"url\":\"https://store.steampowered.com/app/220\"}");
        var products = mock(ProductRepository.class);
        var history = mock(PriceHistoryRepository.class);
        var registry = mock(PriceObservationRegistry.class);
        when(registry.registerIfNew(any(), any(), any())).thenReturn(true);
        when(products.save(any(Product.class))).thenAnswer(call -> call.getArgument(0));
        var consumer = new ProductPriceConsumer(new PriceAnalysisService(products, history, registry));

        // When — используется настоящий consumer и бизнес-сервис, репозитории изолированы.
        consumer.listenProductPrices(new ConsumerRecord<>("raw", 2, 17L, "key", message));

        // Then — defaults действуют в сохраняемом состоянии, неизвестность не становится false.
        var captured = ArgumentCaptor.forClass(Product.class);
        verify(products).save(captured.capture());
        assertThat(captured.getValue().getCurrentPrice()).isEqualByComparingTo(price);
        assertThat(captured.getValue()).extracting("countryCode", "currentCurrency", "currentIsFree")
                .containsExactly("ru", "RUB", null);
    }
}
