package io.github.solar.analytics.service;

import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import io.github.solar.analytics.repository.PriceHistoryRepository;
import io.github.solar.analytics.repository.ProductRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.UUID;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Проверяет INV-04 с изолированным регистратором. */
class ObservationIdentityTest {

    private final ProductRepository products = mock(ProductRepository.class);
    private final PriceHistoryRepository history = mock(PriceHistoryRepository.class);
    private final PriceObservationRegistry registry = mock(PriceObservationRegistry.class);
    private final PriceAnalysisService service = new PriceAnalysisService(products, history, registry);

    /** Отсутствие или изменение координат не влияет на UUID нового формата. */
    @Test
    void shouldUseEventId_WhenTransportChanges() {
        // Given
        UUID id = UUID.fromString("00000000-0000-4000-8000-000000000001");
        var message = deserialize("""
                {"externalId":"220","title":"Game","price":100,"schemaVersion":3,
                 "countryCode":"ru","currency":"RUB","isFree":false,"eventId":"%s"}
                """.formatted(id));
        when(registry.registerIfNew(any(), any(), any())).thenReturn(true);
        when(products.save(any())).thenAnswer(call -> call.getArgument(0));
        // When
        var first = service.analyzePrice(message, "raw", 1, 17L);
        var second = service.analyzePrice(message, "other", 2, 42L);
        var withoutCoordinates = service.analyzePrice(message, null, null, null);
        // Then
        assertThat(first).isEqualTo(new ObservationIdentity.Event(id)).isEqualTo(second).isEqualTo(withoutCoordinates);
    }

    /** Тройка координат полностью определяет ключ независимо от объекта DTO. */
    @ParameterizedTest
    @ValueSource(strings = {
            "{\"externalId\":\"220\",\"title\":\"Game\",\"price\":100}",
            """
            {"externalId":"220","title":"Game","price":100,"schemaVersion":2,
             "countryCode":"ru","currency":"RUB","isFree":false}
            """
    })
    void shouldUseRecordCoordinates_WhenUuidIsAbsent(String json) {
        // Given
        when(registry.registerIfNew(any(), any(), any())).thenReturn(true);
        when(products.save(any())).thenAnswer(call -> call.getArgument(0));
        // When
        var first = service.analyzePrice(deserialize(json), "raw", 0, 0L);
        var replay = service.analyzePrice(deserialize(json), "raw", 0, 0L);
        var next = service.analyzePrice(deserialize(json), "raw", 0, 1L);
        // Then
        assertThat(first).isEqualTo(new ObservationIdentity.Record("raw", 0, 0L)).isEqualTo(replay).isNotEqualTo(next);
    }

    /** Некорректные значения отклоняются до обращения к репозиториям. */
    @ParameterizedTest
    @CsvSource({"'',0,0,originalTopic", "' ',0,0,originalTopic", "raw,-1,0,originalPartition", "raw,0,-1,originalOffset"})
    void shouldRejectInvalidCoordinates_WhenRecordIsRequired(String topic, int partition, long offset, String field) {
        // Given
        var message = deserialize("{\"externalId\":\"220\",\"title\":\"Game\",\"price\":100}");
        // When / Then
        assertThatThrownBy(() -> service.analyzePrice(message, topic, partition, offset))
                .isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                        error -> assertThat(error.getField()).isEqualTo(field));
        verifyNoInteractions(registry, products, history);
    }
}
