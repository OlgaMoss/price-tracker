package io.github.solar.analytics.kafka;

import io.github.solar.analytics.exception.EventContentConflictException;
import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import io.github.solar.analytics.exception.UnsupportedFingerprintVersionException;
import io.github.solar.analytics.service.ObservationIdentity;
import io.github.solar.analytics.service.PriceAnalysisService;
import io.github.solar.analytics.service.PriceObservationRegistry;
import io.github.solar.common.dto.ProductPriceMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;
import java.util.Set;
import java.util.UUID;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.verifyNoInteractions;

/** INV-07/08/12. Отказ регистрации на реальном пути listener → сервис → PostgreSQL. */
@SpringBootTest
@ActiveProfiles("test")
@Testcontainers
class PriceRegistrationFailurePostgresTest {

    private static final UUID ID = UUID.fromString("00000000-0000-4000-8000-000000000001");

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired private ProductPriceConsumer consumer;
    @Autowired private PriceAnalysisService service;
    @Autowired private JdbcTemplate jdbc;
    @MockitoSpyBean private PriceObservationRegistry registry;

    /** Каждое чтение после возврата сервиса наблюдает отдельно зафиксированные данные. */
    @BeforeEach
    void prepare() {
        jdbc.execute("TRUNCATE processed_price_messages, price_history, products");
    }

    /** Ни совпадение байтов v1, ни изменение содержимого не позволяют интерпретировать алгоритм 99. */
    @ParameterizedTest(name = "restore v1, EVENT={0}")
    @ValueSource(booleans = {true, false})
    void shouldPreserveMarkerAndRecheckContent_WhenCompatibilityIsRestored(boolean event) {
        // Given
        var original = record(event, "Game");
        consumer.listenProductPrices(original);
        assertThat(jdbc.update("UPDATE processed_price_messages SET fingerprint_version=99")).isOne();
        var before = snapshot();
        // When — сначала совпадающий, затем отличающийся payload при неизвестной версии.
        for (String title : List.of("Game", "Other")) {
            var failure = catchThrowable(() -> consumer.listenProductPrices(record(event, title)));
            assertThat(failure).isNotNull();
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                assertThat(cause).isNotInstanceOf(EventContentConflictException.class);
            }
            assertThat(snapshot()).isEqualTo(before);
        }
        // Then — возвращаем фактическую версию исходных байтов v1 только в тестовой БД.
        assertThat(jdbc.update("UPDATE processed_price_messages SET fingerprint_version=1")).isOne();
        var restored = snapshot();
        consumer.listenProductPrices(record(event, "Game"));
        assertThat(snapshot()).isEqualTo(restored);
        assertThat(catchThrowable(() -> consumer.listenProductPrices(record(event, "Other"))))
                .isExactlyInstanceOf(EventContentConflictException.class);
        assertThat(snapshot()).isEqualTo(restored);
    }

    /** Проверяет отдельную категорию на выходе сервиса и её доступность через обёртки listener. */
    @ParameterizedTest(name = "unsupported, EVENT={0}, title={1}")
    @CsvSource({"true,Game", "false,Game", "true,Other", "false,Other"})
    void shouldExposeUnsupportedVersion_WhenServiceAndListenerReadUnknownMarker(boolean event, String title) {
        // Given
        consumer.listenProductPrices(record(event, "Game"));
        var input = record(event, title);
        assertThat(jdbc.update("UPDATE processed_price_messages SET fingerprint_version=99")).isOne();
        var before = snapshot();
        ObservationIdentity key = event ? new ObservationIdentity.Event(ID) : new ObservationIdentity.Record("raw", 2, 17L);
        // When
        var direct = catchThrowable(() -> service.analyzePrice(input.value(), input.topic(), input.partition(), input.offset()));
        var wrapped = catchThrowable(() -> consumer.listenProductPrices(input));
        // Then
        assertAll(() -> assertDiagnostic(direct, key), () -> assertDiagnostic(wrapped, key),
                () -> assertThat(snapshot()).isEqualTo(before));
    }

    private static void assertDiagnostic(Throwable failure, ObservationIdentity key) {
        assertThat(failure).as("UNSUPPORTED_FINGERPRINT_VERSION").isNotNull();
        Throwable diagnostic = failure;
        while (diagnostic != null && !(diagnostic instanceof UnsupportedFingerprintVersionException)) {
            assertThat(diagnostic).isNotInstanceOf(EventContentConflictException.class);
            diagnostic = diagnostic.getCause();
        }
        assertThat(diagnostic).as("UNSUPPORTED_FINGERPRINT_VERSION в цепочке %s", failure)
                .isInstanceOfSatisfying(UnsupportedFingerprintVersionException.class, error -> {
                    assertThat(error.getCategory()).isEqualTo("UNSUPPORTED_FINGERPRINT_VERSION");
                    assertThat(error.getStoredVersion()).isEqualTo(99);
                    assertThat(error.getSupportedVersions()).isEqualTo(Set.of(1));
                    assertThat(error.getIdentity()).isEqualTo(key);
                    assertThat(error.getMessage()).doesNotContain(ID.toString(), "raw", "Game", "Other");
                });
    }

    /** Проверяет первичную доставку и ложный дубль после корректного title с вопросительным знаком. */
    @ParameterizedTest(name = "markerExists={0}")
    @ValueSource(booleans = {false, true})
    void shouldRejectMalformedTitleBeforeRegistration_WhenKafkaDeliversUnpairedSurrogate(boolean markerExists) {
        // Given
        if (markerExists) {
            consumer.listenProductPrices(record(true, "?"));
        }
        var before = snapshot();
        var input = record(true, "\\uD800");
        assertThat(input.value().getTitle().charAt(0)).isEqualTo((char) 0xD800);
        clearInvocations(registry);
        // When
        var failure = catchThrowable(() -> consumer.listenProductPrices(input));
        // Then
        assertAll(() -> assertThat(failure).isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                        error -> assertThat(error.getField()).isEqualTo("title")),
                () -> verifyNoInteractions(registry),
                () -> assertThat(snapshot()).isEqualTo(before));
    }

    /** Фиксированные идентичности для настоящего Kafka JsonDeserializer. */
    private static ConsumerRecord<String, ProductPriceMessage> record(boolean event, String title) {
        String context = event ? """
                ,"schemaVersion":3,"countryCode":"ru","currency":"RUB","isFree":false,"eventId":"%s"
                """.formatted(ID) : "";
        String json = """
                {"externalId":"220","price":100,"title":"%s"%s}
                """.formatted(title, context);
        return new ConsumerRecord<>("raw", 2, 17L, "key", deserialize(json));
    }

    /** xmin обнаруживает даже перезапись маркера теми же значениями. */
    private List<?> snapshot() {
        return List.of(jdbc.queryForList("SELECT xmin::text, to_jsonb(m)::text FROM processed_price_messages m ORDER BY 2"),
                jdbc.queryForList("SELECT xmin::text, * FROM products ORDER BY id"),
                jdbc.queryForList("SELECT xmin::text, * FROM price_history ORDER BY id"));
    }
}
