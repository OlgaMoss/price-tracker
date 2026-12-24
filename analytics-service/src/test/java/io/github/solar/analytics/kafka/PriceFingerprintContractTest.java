package io.github.solar.analytics.kafka;

import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import io.github.solar.analytics.service.PriceFingerprint;
import io.github.solar.analytics.validation.ProductPriceMessageValidator;
import io.github.solar.analytics.validation.ProductPriceMessageValidator.PriceContext;
import io.github.solar.common.dto.ProductPriceMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Stream;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/** INV-07. Фиксирует канонизацию семи бизнес-полей независимо от транспорта и идентичности. */
class PriceFingerprintContractTest {

    private static final int VERSION = 1;

    /** Три колонки TSV: имя сценария, независимый SHA-256 и исходный Kafka JSON. */
    private record Vector(String id, String hex, String json) {
        @Override
        public String toString() {
            return id;
        }
    }

    /** Эталоны рассчитаны вне JVM через Python struct.pack(">i", length) и hashlib.sha256. */
    private static List<Vector> vectors() throws IOException {
        try (var input = PriceFingerprintContractTest.class.getResourceAsStream("/fingerprint-v1.tsv")) {
            assertThat(input).as("fingerprint-v1.tsv").isNotNull();
            return new String(input.readAllBytes(), StandardCharsets.UTF_8).lines().map(line -> {
                String[] columns = line.split("\t", 3);
                return new Vector(columns[0], columns[1], columns[2]);
            }).toList();
        }
    }

    /** Выбирает неизменяемый вход для попарных сравнений. */
    private static String json(String id) throws IOException {
        return vectors().stream().filter(v -> v.id().equals(id)).findFirst().orElseThrow().json();
    }

    /** Проверяет пригодность всех входов отдельно от наличия API вычисления отпечатка. */
    @Test
    void shouldValidateGoldenInputs_WhenLoadingVersionOne() throws IOException {
        // Given
        var inputs = vectors();
        // When
        var contexts = inputs.stream().map(v -> ProductPriceMessageValidator.validate(deserialize(v.json()))).toList();
        // Then
        assertThat(inputs).hasSize(17).extracting(Vector::id).doesNotHaveDuplicates();
        assertThat(inputs).allSatisfy(v -> assertThat(v.hex()).matches("[0-9a-f]{64}"));
        assertThat(contexts).contains(new PriceContext("ru", "RUB", null), new PriceContext("ru", null, true));
    }

    /** Сравнивает байты production-результата с фиксированным hex, не пересчитывая эталон. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("vectors")
    void shouldMatchGoldenDigest_WhenComputingVersionOne(Vector vector) throws Exception {
        // Given
        var message = deserialize(vector.json());
        // When
        byte[] actual = fingerprint(message);
        // Then
        assertThat(HexFormat.of().formatHex(actual)).as(vector.id()).isEqualTo(vector.hex());
    }

    /** Дополнительные нули и экспоненциальная запись не меняют точную сумму. */
    @ParameterizedTest
    @ValueSource(strings = {"12.340", "12.34000", "1234e-2"})
    void shouldKeepDigest_WhenPriceRepresentationChanges(String price) throws Exception {
        // Given
        String base = json("FP-01");
        var other = deserialize(base.replace("12.34", price));
        // When
        byte[] actual = fingerprint(other);
        // Then
        assertThat(actual).isEqualTo(fingerprint(deserialize(base)));
    }

    /** Меняет только одно поле. Для изменения бесплатности используется платный ноль с той же валютой. */
    @ParameterizedTest(name = "{0} / {1}")
    @CsvSource({
            "FP-01, FP-10-externalId", "FP-01, FP-10-countryCode", "FP-01, FP-10-price",
            "FP-01, FP-10-currency", "FP-05, FP-10-isFree", "FP-01, FP-10-title", "FP-01, FP-10-url",
            "FP-07, FP-08", "FP-09a, FP-09b", "FP-01, FP-04"
    })
    void shouldDistinguishContent_WhenValuesOrFieldBoundariesChange(String first, String second) throws Exception {
        // Given
        var left = deserialize(json(first));
        var right = deserialize(json(second));
        // When
        byte[] original = fingerprint(left);
        byte[] changed = fingerprint(right);
        // Then
        assertThat(changed).isNotEqualTo(original);
    }

    /** Порядок свойств, UUID и версия сообщения по отдельности не входят в бизнес-содержимое. */
    @ParameterizedTest
    @MethodSource("equivalentMessages")
    void shouldKeepDigest_WhenOnlyEnvelopeChanges(String json) throws Exception {
        // Given
        var base = deserialize(json("FP-01"));
        var changed = deserialize(json);
        // When
        byte[] actual = fingerprint(changed);
        // Then
        assertThat(actual).isEqualTo(fingerprint(base));
    }

    /** Валидный v2 не может содержать eventId, поэтому для него убираются оба признака v3. */
    private static Stream<String> equivalentMessages() throws IOException {
        String base = json("FP-01");
        String event = "b59c035d-a54d-44cc-bf30-70acd86be832";
        return Stream.of(
                base.replace("\"externalId\":\"steam-220\",", "").replace("}", ",\"externalId\":\"steam-220\"}"),
                base.replace(event, "159ac5fa-e166-4b68-85b6-fd88e77876ad"),
                base.replace("\"schemaVersion\":3,\"eventId\":\"" + event + "\"", "\"schemaVersion\":2"));
    }

    /** Один payload с разными координатами, ключами и заголовками читается штатным Kafka deserializer. */
    @Test
    void shouldKeepDigest_WhenKafkaMetadataChanges() throws Exception {
        // Given
        byte[] payload = json("FP-01").getBytes(StandardCharsets.UTF_8);
        var first = new ConsumerRecord<>("raw-prices", 0, 17L, "steam-220:ru", payload);
        var other = new ConsumerRecord<>("replay", 3, 92L, "another-key", payload);
        other.headers().add("__TypeId__", ProductPriceMessage.class.getName().getBytes(StandardCharsets.UTF_8));
        other.headers().add("processedAt", "2026-12-22T12:00:00Z".getBytes(StandardCharsets.UTF_8));
        // When
        var original = deserialize(first.topic(), new RecordHeaders(first.headers()), first.value());
        var replay = deserialize(other.topic(), new RecordHeaders(other.headers()), other.value());
        // Then
        assertThat(fingerprint(replay)).isEqualTo(fingerprint(original));
    }

    /** BUG-02 должен отклонить сумму до обращения к вычислителю, без округления. */
    @ParameterizedTest
    @ValueSource(strings = {"12.345", "0.001", "12.34001"})
    void shouldRejectPriceBeforeFingerprint_WhenRoundingWouldBeRequired(String price) throws Exception {
        // Given
        var message = deserialize(json("FP-01").replace("12.34", price));
        // When
        Throwable failure = catchThrowable(() -> fingerprint(message));
        // Then
        assertThat(failure).isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                error -> assertThat(error.getField()).isEqualTo("price"));
    }

    /** Передаёт вычислителю проверенный контекст того же сообщения. */
    private static byte[] fingerprint(ProductPriceMessage message) {
        PriceContext context = ProductPriceMessageValidator.validate(message);
        return PriceFingerprint.compute(VERSION, message, context);
    }
}
