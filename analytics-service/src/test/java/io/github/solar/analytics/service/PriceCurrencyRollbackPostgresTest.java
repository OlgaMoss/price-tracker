package io.github.solar.analytics.service;

import io.github.solar.analytics.entity.PriceHistory;
import io.github.solar.analytics.repository.PriceHistoryRepository;
import io.github.solar.common.dto.ProductPriceMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

/** Проверяет настоящий rollback бизнес-транзакции при отказе истории; общей тестовой транзакции нет. */
@SpringBootTest
@ActiveProfiles("test")
@Testcontainers(disabledWithoutDocker = true)
class PriceCurrencyRollbackPostgresTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired
    private PriceAnalysisService service;
    @Autowired
    private JdbcTemplate jdbc;
    @MockitoSpyBean
    private PriceHistoryRepository history;

    /** Очищает только данные изолированного контейнера между сценариями. */
    @BeforeEach
    void clearData() {
        jdbc.update("DELETE FROM price_history");
        jdbc.update("DELETE FROM products");
    }

    /** Проверяет откат создания и обновления, включая все новые колонки после GREEN. */
    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "true, true"})
    void shouldRollbackEntireState_WhenHistorySaveFails(boolean existing, boolean free) {
        // Given — seed committed отдельной транзакцией настоящего proxied-сервиса.
        if (existing) {
            service.analyzePrice(message("RUB", "100"));
        }
        var productsBefore = jdbc.queryForList("SELECT * FROM products ORDER BY id");
        var historyBefore = jdbc.queryForList("SELECT * FROM price_history ORDER BY id");
        var observation = message("USD", free ? "0.00" : "5");
        observation.setIsFree(free);
        doAnswer(call -> {
            // Принудительно отправляем изменение товара в PostgreSQL до отказа записи истории.
            history.flush();
            assertThat(jdbc.queryForMap("SELECT * FROM products"))
                    .containsEntry("current_currency", "USD")
                    .containsEntry("current_is_free", free)
                    .containsEntry("currency_sequence", existing ? 2L : 1L);
            assertThat(jdbc.queryForObject("SELECT current_price FROM products", java.math.BigDecimal.class))
                    .isEqualByComparingTo(observation.getPrice());
            throw new DataIntegrityViolationException("forced history write failure");
        }).when(history).save(any(PriceHistory.class));
        // When
        assertThatThrownBy(() -> service.analyzePrice(observation))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("forced history");
        // Then — JDBC читает committed-состояние вне JPA cache; identity gaps при rollback допустимы.
        assertThat(jdbc.queryForList("SELECT * FROM products ORDER BY id")).isEqualTo(productsBefore);
        assertThat(jdbc.queryForList("SELECT * FROM price_history ORDER BY id")).isEqualTo(historyBefore);
    }

    private static ProductPriceMessage message(String currency, String price) {
        return ProductPriceMessage.builder().externalId("steam-220").title("Half-Life 2").price(new java.math.BigDecimal(price))
                .schemaVersion(2).countryCode("ru").currency(currency).isFree(false).build();
    }
}
