package io.github.solar.analytics.service;

import io.github.solar.analytics.exception.EventContentConflictException;
import io.github.solar.analytics.validation.ProductPriceMessageValidator;
import io.github.solar.common.dto.ProductPriceMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/** INV-05/06/08/09/10. Прокси сервиса завершает транзакцию до независимого чтения через JDBC. */
@SpringBootTest
@ActiveProfiles("test")
@Testcontainers
class PriceDeduplicationPostgresTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired
    private PriceAnalysisService service;
    @Autowired
    private JdbcTemplate jdbc;
    @Autowired
    private PlatformTransactionManager transactionManager;
    @Autowired
    private PriceObservationRegistry registry;

    /** Изоляция сценариев без общей тестовой транзакции и без создания отсутствующей V3. */
    @BeforeEach
    void clearData() {
        assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
        jdbc.update("DELETE FROM price_history");
        jdbc.update("DELETE FROM products");
        if (hasMarkers()) {
            jdbc.update("DELETE FROM processed_price_messages");
        }
    }

    /** INV-05. Немедленный и поздний replay должны сохранять даже времена и номера строк. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldPreserveCommittedState_WhenFirstObservationIsReplayed(boolean late) {
        // Given
        var a = observation(1, 100);
        var b = observation(2, 80);
        service.analyzePrice(a);
        if (late) {
            service.analyzePrice(b);
        }
        var before = snapshot();
        // When
        service.analyzePrice(observation(1, 100));
        // Then
        assertAll(() -> assertThat(snapshot()).isEqualTo(before),
                () -> assertOffer(late ? "80.00" : "100.00", late ? List.of("100.00", "80.00") : List.of("100.00")),
                () -> assertMarkers(late ? List.of(a, b) : List.of(a)));
    }

    /** INV-06. Разные UUID при равном содержимом получают два маркера и одну запись истории. */
    @Test
    void shouldRegisterBothEvents_WhenOnlyIdDiffers() {
        // Given
        var a = observation(1, 100);
        var b = observation(2, 100);
        service.analyzePrice(a);
        var before = business();
        // When
        service.analyzePrice(b);
        // Then
        assertThat(business()).isEqualTo(before);
        assertOffer("100.00", List.of("100.00"));
        assertMarkers(List.of(a, b));
    }

    /** INV-05/06. B не меняло цену при первом применении и не должно отменить более позднее C. */
    @Test
    void shouldKeepLowerPrice_WhenPreviouslyUnchangedObservationReturns() {
        // Given
        var a = observation(1, 100);
        var b = observation(2, 100);
        var c = observation(3, 80);
        service.analyzePrice(a);
        service.analyzePrice(b);
        service.analyzePrice(c);
        var before = snapshot();
        // When
        service.analyzePrice(observation(2, 100));
        // Then
        assertAll(() -> assertThat(snapshot()).isEqualTo(before),
                () -> assertOffer("80.00", List.of("100.00", "80.00")),
                () -> assertMarkers(List.of(a, b, c)));
    }

    /** INV-05. Replay старой валюты не должен завершать новую бесплатную последовательность. */
    @Test
    void shouldKeepFreeSequence_WhenOriginalPaidObservationReturns() {
        // Given
        var paid = observation(1, 100);
        var free = observation(2, 0);
        free.setIsFree(true);
        free.setCurrency(null);
        service.analyzePrice(paid);
        service.analyzePrice(free);
        var before = snapshot();
        // When
        service.analyzePrice(observation(1, 100));
        // Then
        assertAll(() -> assertThat(snapshot()).isEqualTo(before),
                () -> assertThat(jdbc.queryForMap("SELECT * FROM products"))
                        .containsEntry("current_price", new BigDecimal("0.00")).containsEntry("current_is_free", true)
                        .containsEntry("current_currency", null).containsEntry("currency_sequence", 2L),
                () -> assertThat(jdbc.queryForList("""
                        SELECT concat(price, '/', coalesce(currency, '-'), '/', is_free::text, '/', currency_sequence)
                        FROM price_history ORDER BY id
                        """, String.class)).containsExactly("100.00/RUB/false/1", "0.00/-/true/2"),
                () -> assertMarkers(List.of(paid, free)));
    }

    /** INV-08. Платный ноль позволяет изменить только isFree, сохраняя валидную сумму и валюту. */
    @ParameterizedTest
    @ValueSource(strings = {"price", "countryCode", "isFree", "title", "url", "currency", "externalId"})
    void shouldReportPermanentConflict_WhenOneFieldChangesForCommittedId(String field) {
        // Given
        var original = observation(1, 0);
        var changed = observation(1, 0);
        switch (field) {
            case "price" -> changed.setPrice(new BigDecimal("1.00"));
            case "countryCode" -> changed.setCountryCode("us");
            case "isFree" -> changed.setIsFree(true);
            case "title" -> changed.setTitle("Another title");
            case "url" -> changed.setUrl("https://example.org/other");
            case "currency" -> changed.setCurrency("USD");
            case "externalId" -> changed.setExternalId("steam-570");
            default -> throw new AssertionError(field);
        }
        ProductPriceMessageValidator.validate(changed);
        service.analyzePrice(original);
        var before = snapshot();
        // When
        var failure = catchThrowable(() -> service.analyzePrice(changed));
        // Then — имя будущего исключения проверяется без production-заглушки.
        assertAll(() -> assertThat(failure).isNotNull().extracting(e -> e.getClass().getName())
                        .isEqualTo("io.github.solar.analytics.exception.EventContentConflictException"),
                () -> assertThat(snapshot()).isEqualTo(before),
                () -> assertMarkers(List.of(original)));
    }

    /** INV-09. xmin трёх записей доказывает общий PostgreSQL transaction ID при INSERT и UPDATE. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldCommitInSamePhysicalTransaction_WhenCreatingOrUpdating(boolean existing) {
        // Given
        var a = observation(1, 100);
        var b = observation(2, 80);
        if (existing) {
            service.analyzePrice(a);
        }
        // When
        service.analyzePrice(b);
        // Then
        assertOffer("80.00", existing ? List.of("100.00", "80.00") : List.of("80.00"));
        assertMarkers(existing ? List.of(a, b) : List.of(b));
        assertThat(jdbc.queryForObject("""
                SELECT m.xmin = p.xmin AND p.xmin = h.xmin
                FROM processed_price_messages m CROSS JOIN products p JOIN price_history h ON h.product_id=p.id
                WHERE m.event_id=? AND h.price=80
                """, Boolean.class, b.getEventId())).isTrue();
    }

    /** INV-09/10. Проверяет видимость регистрации до INSERT товара и откат сразу после неё. */
    @Test
    void shouldRollbackRegistration_WhenFailurePrecedesProductWrite() {
        // Given
        assertThat(hasMarkers()).as("V3 processed_price_messages").isTrue();
        var a = observation(1, 100);
        jdbc.execute("""
                CREATE FUNCTION fail_after_registration() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM processed_price_messages
                                   WHERE event_id='00000000-0000-0000-0000-000000000001'
                                     AND xmin::text=pg_current_xact_id()::text) THEN
                        RAISE EXCEPTION 'marker missing in product transaction';
                    END IF;
                    RAISE EXCEPTION 'forced after registration';
                END $$
                """);
        jdbc.execute("CREATE TRIGGER registration_fault BEFORE INSERT ON products FOR EACH ROW EXECUTE FUNCTION fail_after_registration()");
        // When
        Throwable failure;
        try {
            failure = catchThrowable(() -> service.analyzePrice(a));
        } finally {
            jdbc.execute("DROP TRIGGER registration_fault ON products");
            jdbc.execute("DROP FUNCTION fail_after_registration()");
        }
        // Then
        assertThat(failure).hasStackTraceContaining("forced after registration");
        assertThat(business()).isEqualTo(List.of(List.of(), List.of()));
        assertMarkers(List.of());
        service.analyzePrice(a);
        assertOffer("100.00", List.of("100.00"));
        assertMarkers(List.of(a));
    }

    /** INV-10/12. Постороннее нарушение unique при записи Product нельзя принять за повтор UUID. */
    @Test
    void shouldPropagateUnrelatedUniqueViolation_WhenProductInsertFails() {
        // Given
        var a = observation(1, 100);
        var b = observation(2, 80);
        b.setCountryCode("us");
        service.analyzePrice(a);
        var before = snapshot();
        jdbc.execute("CREATE UNIQUE INDEX test_title_unique ON products(title)");
        // When
        Throwable failure;
        try {
            failure = catchThrowable(() -> service.analyzePrice(b));
        } finally {
            jdbc.execute("DROP INDEX test_title_unique");
        }
        // Then
        assertThat(failure).hasStackTraceContaining("test_title_unique").rootCause()
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23505"));
        assertThat(snapshot()).isEqualTo(before);
        service.analyzePrice(b);
        assertThat(jdbc.queryForList("SELECT country_code FROM products ORDER BY country_code", String.class))
                .containsExactly("ru", "us");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM price_history", Integer.class)).isEqualTo(2);
        assertMarkers(List.of(a, b));
    }

    /** INV-12. ON CONFLICT регистратора не должен скрыть нарушение постороннего индекса. */
    @Test
    void shouldExposeUnrelatedUniqueViolation_WhenMarkerInsertFails() {
        // Given — только в тесте вводим ограничение, которого не должно быть в V3.
        assertThat(hasMarkers()).as("V3 processed_price_messages").isTrue();
        var a = observation(1, 100);
        var b = observation(2, 100);
        service.analyzePrice(a);
        var before = snapshot();
        jdbc.execute("CREATE UNIQUE INDEX test_digest_unique ON processed_price_messages(fingerprint)");
        // When
        Throwable failure;
        try {
            failure = catchThrowable(() -> service.analyzePrice(b));
        } finally {
            jdbc.execute("DROP INDEX test_digest_unique");
        }
        // Then
        assertThat(failure).hasStackTraceContaining("test_digest_unique").rootCause()
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23505"));
        assertThat(snapshot()).isEqualTo(before);
        service.analyzePrice(b);
        assertMarkers(List.of(a, b));
        assertOffer("100.00", List.of("100.00"));
    }

    /** INV-09/10. Отложенный триггер видит обе записи после flush и срывает commit на стороне БД. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldRollbackAndAllowRetry_WhenFlushedHistoryFailsAtCommit(boolean existing) {
        // Given
        var a = observation(1, 100);
        var b = observation(2, 80);
        if (existing) {
            service.analyzePrice(a);
        }
        var before = snapshot();
        jdbc.execute("""
                CREATE FUNCTION fail_flushed_history() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM products WHERE id=NEW.product_id AND current_price=NEW.price) THEN
                        RAISE EXCEPTION 'product not flushed';
                    END IF;
                    RAISE EXCEPTION 'forced history failure after flush';
                END $$
                """);
        jdbc.execute("""
                CREATE CONSTRAINT TRIGGER history_fault AFTER INSERT ON price_history
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_flushed_history()
                """);
        // When
        Throwable failure;
        try {
            failure = catchThrowable(() -> service.analyzePrice(b));
        } finally {
            jdbc.execute("DROP TRIGGER history_fault ON price_history");
            jdbc.execute("DROP FUNCTION fail_flushed_history()");
        }
        // Then
        assertThat(failure).hasStackTraceContaining("forced history failure after flush");
        assertThat(snapshot()).isEqualTo(before);
        service.analyzePrice(b);
        assertOffer("80.00", existing ? List.of("100.00", "80.00") : List.of("80.00"));
        assertMarkers(existing ? List.of(a, b) : List.of(b));
    }

    /** JDBC и JPA используют один источник, регистратор не открывает собственную транзакцию. */
    @Test
    void shouldRequireJpaTransaction_WhenRegistryIsCalledDirectly() {
        // Given
        var message = observation(1, 100);
        var context = ProductPriceMessageValidator.validate(message);
        assertThat(transactionManager).isInstanceOfSatisfying(JpaTransactionManager.class,
                jpa -> assertThat(jpa.getDataSource()).isSameAs(jdbc.getDataSource()));
        // When / Then
        assertThatThrownBy(() -> registry.registerIfNew(new ObservationIdentity.Event(message.getEventId()), message, context))
                .isInstanceOf(IllegalTransactionStateException.class);
        assertMarkers(List.of());
    }

    /** Повтор RECORD проверяет содержимое по координатам до бизнес-изменений. */
    @Test
    void shouldRejectChangedContent_WhenRecordCoordinatesMatch() {
        // Given
        var message = ProductPriceMessage.builder().externalId("220").title("Game").price(BigDecimal.TEN).build();
        service.analyzePrice(message, "raw", 2, 17L);
        var before = snapshot();
        // When
        message.setPrice(BigDecimal.ONE);
        var failure = catchThrowable(() -> service.analyzePrice(message, "raw", 2, 17L));
        // Then
        assertThat(failure).isExactlyInstanceOf(EventContentConflictException.class);
        assertThat(snapshot()).isEqualTo(before);
    }

    /** Даже совпадение байтов v1 не разрешает принять неизвестную версию за дубль. */
    @Test
    void shouldFailVisibly_WhenStoredVersionIsUnsupported() {
        // Given
        var message = observation(1, 100);
        service.analyzePrice(message);
        jdbc.update("UPDATE processed_price_messages SET fingerprint_version=99 WHERE event_id=?", message.getEventId());
        var before = snapshot();
        // When
        var failure = catchThrowable(() -> service.analyzePrice(message, "raw", 2, 17L));
        // Then
        assertThat(failure).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("99");
        assertThat(snapshot()).isEqualTo(before);
    }

    /** Имитирует ноль вставленных строк без доступного маркера. Успешный дубль исключён. */
    @Test
    void shouldFailVisibly_WhenInsertReturnsZeroWithoutMarker() {
        // Given
        var before = snapshot();
        jdbc.execute("""
                CREATE FUNCTION skip_marker() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RETURN NULL; END $$
                """);
        jdbc.execute("CREATE TRIGGER skip_marker BEFORE INSERT ON processed_price_messages FOR EACH ROW EXECUTE FUNCTION skip_marker()");
        // When
        Throwable failure;
        try {
            failure = catchThrowable(() -> service.analyzePrice(observation(1, 100)));
        } finally {
            jdbc.execute("DROP TRIGGER skip_marker ON processed_price_messages");
            jdbc.execute("DROP FUNCTION skip_marker()");
        }
        // Then
        assertThat(failure).isInstanceOf(EmptyResultDataAccessException.class);
        assertThat(snapshot()).isEqualTo(before);
    }

    /** Устойчивые ID упрощают сопоставление наблюдений с физическими строками. */
    private static ProductPriceMessage observation(long id, int price) {
        return ProductPriceMessage.builder().schemaVersion(3).eventId(new UUID(0, id))
                .externalId("steam-220").countryCode("ru").currency("RUB").isFree(false)
                .title("Game").url("https://example.org/220").price(BigDecimal.valueOf(price).setScale(2)).build();
    }

    /** Снимок содержит также id, timestamps и исторический валютный контекст. */
    private List<?> business() {
        return List.of(jdbc.queryForList("SELECT * FROM products ORDER BY id"),
                jdbc.queryForList("SELECT * FROM price_history ORDER BY id"));
    }

    /** До V3 проверяем бизнес-эффекты отдельно, не подменяя отсутствующую таблицу пустой. */
    private List<?> snapshot() {
        return List.of(business(), hasMarkers() ? jdbc.queryForList("""
                SELECT xmin::text, to_jsonb(m)::text FROM processed_price_messages m ORDER BY event_id
                """) : "V3 absent");
    }

    /** Проверяет доступность схемы до чтения маркеров. */
    private boolean hasMarkers() {
        return jdbc.queryForObject("SELECT to_regclass('processed_price_messages') IS NOT NULL", Boolean.class);
    }

    /** Сверяет единственное предложение и все снимки цены, включая контекст каждой записи. */
    private void assertOffer(String price, List<String> history) {
        assertThat(jdbc.queryForList("""
                SELECT external_id,country_code,current_price,current_currency,current_is_free,currency_sequence FROM products
                """)).singleElement().satisfies(row -> assertThat(row)
                .containsEntry("external_id", "steam-220").containsEntry("country_code", "ru")
                .containsEntry("current_price", new BigDecimal(price)).containsEntry("current_currency", "RUB")
                .containsEntry("current_is_free", false).containsEntry("currency_sequence", 1L));
        assertThat(jdbc.queryForList("""
                SELECT price::text FROM price_history WHERE currency='RUB' AND is_free=false AND currency_sequence=1 ORDER BY id
                """, String.class)).containsExactlyElementsOf(history);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM price_history", Integer.class)).isEqualTo(history.size());
    }

    /** Проверяет состав ключей, версию, содержимое и отсутствие координат у EVENT. */
    private void assertMarkers(List<ProductPriceMessage> messages) {
        assertThat(hasMarkers()).as("V3 processed_price_messages").isTrue();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_price_messages", Integer.class)).isEqualTo(messages.size());
        for (var message : messages) {
            var context = ProductPriceMessageValidator.validate(message);
            var expected = HexFormat.of().formatHex(PriceFingerprint.compute(1, message, context));
            assertThat(jdbc.queryForObject("""
                    SELECT encode(fingerprint,'hex') FROM processed_price_messages
                    WHERE event_id=? AND original_topic IS NULL AND original_partition IS NULL AND original_offset IS NULL
                      AND fingerprint_version=1
                    """, String.class, message.getEventId())).isEqualTo(expected);
        }
    }
}
