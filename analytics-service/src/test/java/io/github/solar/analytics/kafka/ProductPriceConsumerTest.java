package io.github.solar.analytics.kafka;

import io.github.solar.analytics.exception.EventContentConflictException;
import io.github.solar.analytics.exception.KafkaMessageProcessingException;
import io.github.solar.analytics.repository.PriceHistoryRepository;
import io.github.solar.analytics.repository.ProductRepository;
import io.github.solar.analytics.service.PriceAnalysisService;
import io.github.solar.analytics.service.PriceObservationRegistry;
import io.github.solar.common.dto.ProductPriceMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * Проверяет делегирование и сохранение причин ошибок на публичной границе Kafka listener.
 */
class ProductPriceConsumerTest {

    private final PriceAnalysisService priceAnalysisService = mock(PriceAnalysisService.class);
    private final ProductPriceConsumer consumer = new ProductPriceConsumer(priceAnalysisService);

    /**
     * Проверяет передачу исходного сообщения сервису без изменения цены.
     */
    @Test
    void shouldDelegateOriginalMessage_WhenMessageIsValid() {
        // Given — цена с допустимым завершающим нулём.
        ProductPriceMessage message = message();

        var record = new ConsumerRecord<>("raw", 2, 17L, "key", message);
        record.headers().add("kafka_dlt-original-topic", new byte[]{'x'});
        record.headers().add("kafka_dlt-original-partition", new byte[4]);
        record.headers().add("kafka_dlt-original-offset", new byte[8]);

        // When — заголовки не должны подменять координаты самой записи.
        consumer.listenProductPrices(record);

        // Then — сервис получает тот же объект ровно один раз.
        verify(priceAnalysisService).analyzePrice(message, "raw", 2, 17L);
        verifyNoMoreInteractions(priceAnalysisService);
        assertThat(message.getPrice()).isEqualTo(new BigDecimal("12.340"));
    }

    /** Смена ключа и координат не заменяет UUID, созданный источником. */
    @Test
    void shouldKeepEventId_WhenTransportKeyChanges() {
        // Given
        UUID id = UUID.fromString("00000000-0000-4000-8000-000000000001");
        var message = ProductPriceMessage.builder().externalId("220").title("Game").price(BigDecimal.ONE)
                .schemaVersion(3).countryCode("ru").currency("RUB").isFree(false).eventId(id).build();
        // When
        consumer.listenProductPrices(new ConsumerRecord<>("raw", 1, 8L, "220:ru", message));
        consumer.listenProductPrices(new ConsumerRecord<>("raw", 2, 9L, "changed", message));
        // Then
        verify(priceAnalysisService).analyzePrice(message, "raw", 1, 8L);
        verify(priceAnalysisService).analyzePrice(message, "raw", 2, 9L);
        assertThat(message.getEventId()).isEqualTo(id);
    }

    /** Конфликт содержимого остаётся отдельной постоянной ошибкой на границе Kafka. */
    @Test
    void shouldPreserveConflict_WhenIdentityHasDifferentContent() {
        // Given
        var record = new ConsumerRecord<>("raw", 2, 17L, "key", message());
        var conflict = new EventContentConflictException();
        doThrow(conflict).when(priceAnalysisService).analyzePrice(record.value(), "raw", 2, 17L);
        // When
        var failure = catchThrowable(() -> consumer.listenProductPrices(record));
        // Then
        assertThat(failure).isSameAs(conflict);
    }

    /** Отказ JDBC в регистраторе не считается дублем и не запускает бизнес-операцию. */
    @Test
    void shouldPropagateConnectionFailure_WhenRegistrationCannotStart() throws SQLException {
        // Given
        var source = mock(DataSource.class);
        var failure = new SQLException("connection unavailable", "08001");
        when(source.getConnection()).thenThrow(failure);
        var registry = new PriceObservationRegistry(new JdbcTemplate(source));
        var products = mock(ProductRepository.class);
        var history = mock(PriceHistoryRepository.class);
        var listener = new ProductPriceConsumer(new PriceAnalysisService(products, history, registry));
        var record = new ConsumerRecord<>("raw", 2, 17L, "key", message());
        // When
        var thrown = catchThrowable(() -> listener.listenProductPrices(record));
        // Then
        assertThat(thrown).isInstanceOf(KafkaMessageProcessingException.class)
                .hasCauseInstanceOf(CannotGetJdbcConnectionException.class).hasRootCause(failure);
        verifyNoInteractions(products, history);
    }

    /**
     * Проверяет сохранение исходного объекта инфраструктурной ошибки через обёртку listener.
     */
    @Test
    void shouldPreserveOriginalCause_WhenDatabaseIsUnavailable() {
        // Given — сервис сообщает об инфраструктурном отказе.
        ProductPriceMessage message = message();
        RuntimeException original = new DataAccessResourceFailureException("PostgreSQL unavailable");
        doThrow(original).when(priceAnalysisService).analyzePrice(message, "raw", 2, 17L);

        // When — исключение пересекает границу listener.
        Throwable failure = catchThrowable(() -> consumer.listenProductPrices(new ConsumerRecord<>("raw", 2, 17L, "key", message)));

        // Then — существующая обёртка сохраняет исходное исключение.
        assertThat(failure).isInstanceOf(KafkaMessageProcessingException.class).hasCause(original);
    }

    /**
     * Проверяет сохранение причины неизвестной ошибки без признания её ошибкой содержимого.
     */
    @Test
    void shouldPreserveOriginalCause_WhenUnexpectedFailureOccurs() {
        // Given — тип ошибки не относится к заранее известной категории.
        ProductPriceMessage message = message();
        RuntimeException original = new IllegalStateException("Unexpected analysis failure");
        doThrow(original).when(priceAnalysisService).analyzePrice(message, "raw", 2, 17L);

        // When — вызываем listener.
        Throwable failure = catchThrowable(() -> consumer.listenProductPrices(new ConsumerRecord<>("raw", 2, 17L, "key", message)));

        // Then — исходный объект остаётся доступен через cause.
        assertThat(failure).isInstanceOf(KafkaMessageProcessingException.class).hasCause(original);
    }

    /**
     * Проверяет null-safe делегирование и сохранение ошибки сервиса без будущих production-классов.
     */
    @Test
    void shouldPreserveServiceFailure_WhenMessageIsNull() {
        // Given — маркер представляет ошибку проверки null-сообщения внутри сервиса.
        RuntimeException original = new RuntimeException("message: сообщение обязательно");
        doThrow(original).when(priceAnalysisService).analyzePrice(null, "raw", 2, 17L);

        // When — null не должен ломать логирование до обращения к сервису или в catch.
        Throwable failure = catchThrowable(() -> consumer.listenProductPrices(new ConsumerRecord<>("raw", 2, 17L, "key", null)));

        // Then — проверяем идентичность причины независимо от наличия транспортной обёртки.
        assertAll(
                () -> assertThat(causeChain(failure)).contains(original),
                () -> verify(priceAnalysisService).analyzePrice(null, "raw", 2, 17L));
    }

    private static List<Throwable> causeChain(Throwable failure) {
        List<Throwable> causes = new ArrayList<>();
        for (Throwable current = failure; current != null && !causes.contains(current); current = current.getCause()) {
            causes.add(current);
        }
        return causes;
    }

    private static ProductPriceMessage message() {
        return ProductPriceMessage.builder()
                .externalId("steam-220")
                .title("Half-Life 2")
                .price(new BigDecimal("12.340"))
                .build();
    }
}
