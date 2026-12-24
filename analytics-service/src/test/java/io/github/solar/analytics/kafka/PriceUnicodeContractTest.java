package io.github.solar.analytics.kafka;

import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import io.github.solar.analytics.repository.PriceHistoryRepository;
import io.github.solar.analytics.repository.ProductRepository;
import io.github.solar.analytics.service.PriceAnalysisService;
import io.github.solar.analytics.service.PriceFingerprint;
import io.github.solar.analytics.service.PriceObservationRegistry;
import io.github.solar.analytics.validation.ProductPriceMessageValidator;
import io.github.solar.common.dto.ProductPriceMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.UUID;
import java.util.stream.Stream;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/** Разделяет чтение JSON, валидацию Java-строк и допуск к канонизации v1. */
class PriceUnicodeContractTest {

    private static final UUID ID = UUID.fromString("00000000-0000-4000-8000-000000000001");

    /** Числовые аргументы не позволяют XML-отчёту потерять исходный код суррогата. */
    private static Stream<Arguments> malformed() {
        return Stream.of("externalId", "title", "url").flatMap(field ->
                Stream.of(Arguments.of(field, "D800"), Arguments.of(field, "DC00")));
    }

    /** Некорректный Java DTO отклоняется независимо от Jackson. */
    @ParameterizedTest(name = "DTO {0} U+{1}")
    @MethodSource("malformed")
    void shouldRejectUnpairedSurrogate_WhenValidatingManualDto(String field, String hex) {
        // Given
        var message = dto(field, String.valueOf((char) Integer.parseInt(hex, 16)));
        // When
        var failure = catchThrowable(() -> ProductPriceMessageValidator.validate(message));
        // Then
        assertRejected(failure, field);
    }

    /** JSON содержит ASCII escape. Проверка выполняется до преобразования строки в UTF-8. */
    @ParameterizedTest(name = "JSON {0} U+{1}")
    @MethodSource("malformed")
    void shouldRetainCodeUnit_WhenKafkaReadsEscapedSurrogate(String field, String hex) {
        // Given
        String payload = json(field, "\\u" + hex);
        assertThat(payload).contains("\\u" + hex);
        // When
        var message = deserialize(payload);
        // Then
        String actual = switch (field) {
            case "externalId" -> message.getExternalId();
            case "title" -> message.getTitle();
            case "url" -> message.getUrl();
            default -> throw new AssertionError(field);
        };
        assertThat(actual).hasSize(1);
        assertThat((int) actual.charAt(0)).isEqualTo(Integer.parseInt(hex, 16));
    }

    /** Проверяет имя поля и отсутствие обращений к регистратору и обоим репозиториям. */
    @ParameterizedTest(name = "listener {0} U+{1}")
    @MethodSource("malformed")
    void shouldRejectBeforeRegistration_WhenListenerReceivesMalformedText(String field, String hex) {
        // Given
        var message = deserialize(json(field, "\\u" + hex));
        var products = mock(ProductRepository.class);
        var history = mock(PriceHistoryRepository.class);
        var registry = mock(PriceObservationRegistry.class);
        var listener = new ProductPriceConsumer(new PriceAnalysisService(products, history, registry));
        var record = new ConsumerRecord<>("raw", 0, 1L, "key", message);
        // When
        var failure = catchThrowable(() -> listener.listenProductPrices(record));
        // Then
        assertAll(() -> assertRejected(failure, field), () -> verifyNoInteractions(registry, products, history));
    }

    /** Сравнивает реальные байты при пропуске ошибки валидатором. После GREEN вычисление для плохого DTO недостижимо. */
    @ParameterizedTest(name = "same eventId, title=? vs U+{0}")
    @ValueSource(strings = {"D800", "DC00"})
    void shouldExcludeMalformedTitleFromFingerprint_WhenQuestionMarkAlreadyExists(String hex) {
        // Given
        var original = deserialize(json("title", "?"));
        var other = deserialize(json("title", "\\u" + hex));
        assertThat(original.getEventId()).isEqualTo(other.getEventId());
        assertThat(original.getTitle()).isNotEqualTo(other.getTitle());
        byte[] valid = digest(original);
        // When
        try {
            byte[] unexpected = digest(other);
            // Then — фиксируем фактические байты, не объявляя замену символа частью контракта.
            throw new AssertionError("U+" + hex + " допущен к fingerprint: UTF-8=" + bytes(other.getTitle())
                    + ", UTF-8(?)=" + bytes(original.getTitle()) + ", v1=" + HexFormat.of().formatHex(unexpected)
                    + ", v1(?)=" + HexFormat.of().formatHex(valid));
        } catch (InvalidProductPriceMessageException failure) {
            assertRejected(failure, "title");
        }
    }

    /** Валидная пара и литерал '?' сохраняют собственные байты и семантику. */
    @Test
    void shouldPreserveValidUnicode_WhenComparingManualDtoAndJson() {
        // Given
        String face = Character.toString(0x1F600);
        var pair = deserialize(json("title", "\\uD83D\\uDE00"));
        var question = deserialize(json("title", "?"));
        // When
        byte[] pairDigest = digest(pair);
        byte[] questionDigest = digest(question);
        // Then
        assertThat(pair.getTitle()).isEqualTo(face);
        assertThat(bytes(pair.getTitle())).isEqualTo("f09f9880");
        assertThat(bytes(question.getTitle())).isEqualTo("3f");
        assertThat(pairDigest).hasSize(32).isEqualTo(digest(dto("title", face))).isNotEqualTo(questionDigest);
        assertThat(questionDigest).hasSize(32).isEqualTo(digest(dto("title", "?")));
    }

    /** Проверяет диагностируемое поле ошибки. */
    private static void assertRejected(Throwable failure, String field) {
        assertThat(failure).isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                e -> assertThat(e.getField()).isEqualTo(field));
    }

    /** Воспроизводит порядок проверки и вычисления в сервисе. */
    private static byte[] digest(ProductPriceMessage message) {
        return PriceFingerprint.compute(1, message, ProductPriceMessageValidator.validate(message));
    }

    /** Показывает диагностические байты только синтетических символов теста. */
    private static String bytes(String value) {
        return HexFormat.of().formatHex(value.getBytes(StandardCharsets.UTF_8));
    }

    /** Создаёт DTO напрямую, без сериализации. */
    private static ProductPriceMessage dto(String field, String value) {
        return ProductPriceMessage.builder().schemaVersion(3).eventId(ID).countryCode("ru").currency("RUB")
                .isFree(false).price(BigDecimal.TEN).externalId(field.equals("externalId") ? value : "220")
                .title(field.equals("title") ? value : "Game").url(field.equals("url") ? value : "https://example.org").build();
    }

    /** Подставляет escape в одно поле готового JSON, минуя сериализацию повреждённого Java String. */
    private static String json(String field, String value) {
        return """
                {"schemaVersion":3,"eventId":"%s","countryCode":"ru","currency":"RUB","isFree":false,
                 "price":10,"externalId":"%s","title":"%s","url":"%s"}
                """.formatted(ID, field.equals("externalId") ? value : "220", field.equals("title") ? value : "Game",
                field.equals("url") ? value : "https://example.org");
    }
}
