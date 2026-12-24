package io.github.solar.analytics.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import io.github.solar.analytics.validation.ProductPriceMessageValidator;
import io.github.solar.common.dto.ProductPriceMessage;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.stream.Stream;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Проверяет новый Kafka-контракт и запрет legacy defaults для неполных JSON BUG-04. */
class ProductPriceMessageContractTest {

    private static final String BASE = "\"externalId\":\"steam-220\",\"title\":\"Half-Life 2\",\"price\":0.00";
    private static final String PAID = "\"schemaVersion\":2,\"countryCode\":\"ru\",\"currency\":\"USD\",\"isFree\":false";

    /** Проверяет сохранение всех бизнес-полей штатными JSON serializer/deserializer с headers и без них. */
    @ParameterizedTest(name = "free={0}, headers={1}")
    @MethodSource("roundTrips")
    void shouldPreserveNewFields_WhenKafkaJsonRoundTrips(boolean free, boolean headers) throws Exception {
        // Given — валюта намеренно отличается от предполагаемой валюты страны.
        String fields = free ? PAID.replace("\"USD\"", "null").replace("false", "true") : PAID;
        ProductPriceMessage message = deserialize("{" + BASE + "," + fields + ",\"futureField\":\"ignored\"}");
        var recordHeaders = new RecordHeaders();
        var yaml = new YamlPropertiesFactoryBean();
        yaml.setResources(new ClassPathResource("application.yaml"));
        var config = new HashMap<String, Object>();
        String prefix = "spring.kafka.consumer.properties.";
        yaml.getObject().forEach((key, value) -> {
            if (key.toString().startsWith(prefix)) {
                config.put(key.toString().substring(prefix.length()), value);
            }
        });

        // When — повторная сериализация DTO не должна терять новые поля.
        byte[] bytes;
        ProductPriceMessage restored;
        try (var serializer = new JsonSerializer<ProductPriceMessage>();
             var deserializer = new JsonDeserializer<ProductPriceMessage>()) {
            serializer.configure(java.util.Map.of(JsonSerializer.ADD_TYPE_INFO_HEADERS, headers), false);
            bytes = serializer.serialize("raw-prices", recordHeaders, message);
            assertThat(recordHeaders.lastHeader("__TypeId__") != null).isEqualTo(headers);
            deserializer.configure(config, false);
            restored = deserializer.deserialize("raw-prices", recordHeaders, bytes);
        }
        ProductPriceMessageValidator.validate(restored);

        // Then — проверяем наличие поля отдельно от значения null, ноль не подтверждает бесплатность.
        var json = new ObjectMapper().readTree(new String(bytes, StandardCharsets.UTF_8));
        assertThat(json.path("schemaVersion").intValue()).isEqualTo(2);
        assertThat(json.path("countryCode").textValue()).isEqualTo("ru");
        assertThat(json.has("isFree")).isTrue();
        assertThat(json.path("isFree").booleanValue()).isEqualTo(free);
        assertThat(json.has("currency")).isTrue();
        assertThat(json.path("currency").isNull()).isEqualTo(free);
        if (!free) {
            assertThat(json.path("currency").textValue()).isEqualTo("USD");
        }
        assertThat(restored.getPrice()).isEqualByComparingTo("0.00");
        var restoredJson = new ObjectMapper().valueToTree(restored);
        for (String field : new String[]{"schemaVersion", "countryCode", "currency", "isFree"}) {
            assertThat(restoredJson.get(field)).as(field).isEqualTo(json.get(field));
        }
    }

    /** Проверяет отсутствие автоматического исправления частичных, null и неподдерживаемых форматов. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidFields")
    void shouldRejectNewOrPartialMessage_WhenRequiredContextIsInvalid(String fields, String field) {
        // Given — literal JSON проходит реальный Kafka Jackson deserializer, сохраняя различие fixtures.
        ProductPriceMessage message = deserialize("{" + BASE + "," + fields + "}");

        // When — бизнес-валидация не должна принимать это за четырёхполевой legacy.
        Throwable failure = catchThrowable(() -> ProductPriceMessageValidator.validate(message));

        // Then — причина указывает конкретное поле, а не инфраструктурный сбой.
        assertThat(failure).isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                error -> assertThat(error.getField()).isEqualTo(field));
    }

    /** Проверяет сохранение BUG-02 для настоящего старого JSON без новых полей. */
    @ParameterizedTest
    @ValueSource(strings = {"-0.01", "12.345", "100000000", "null"})
    void shouldRejectLegacyPrice_WhenBug02ConstraintsAreViolated(String price) {
        // Given — стабильный старый формат не генерируется текущим DTO.
        var message = deserialize("{\"externalId\":\"steam-220\",\"title\":\"Half-Life 2\",\"price\":" + price + "}");
        // When
        Throwable failure = catchThrowable(() -> ProductPriceMessageValidator.validate(message));
        // Then
        assertThat(failure).isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                error -> assertThat(error.getField()).isEqualTo("price"));
    }

    private static Stream<Arguments> roundTrips() {
        return Stream.of(false, true).flatMap(free -> Stream.of(false, true).map(headers -> Arguments.of(free, headers)));
    }

    private static Stream<Arguments> invalidFields() {
        return Stream.of(
                Arguments.of("\"countryCode\":\"ru\"", "schemaVersion"),
                Arguments.of("\"currency\":\"RUB\"", "schemaVersion"),
                Arguments.of("\"isFree\":false", "schemaVersion"),
                Arguments.of("\"countryCode\":\"ru\",\"currency\":\"RUB\",\"isFree\":false", "schemaVersion"),
                Arguments.of("\"schemaVersion\":null", "schemaVersion"),
                Arguments.of("\"countryCode\":null", "schemaVersion"),
                Arguments.of("\"currency\":null", "schemaVersion"),
                Arguments.of("\"isFree\":null", "schemaVersion"),
                Arguments.of("\"countryCode\":null,\"currency\":null,\"isFree\":null", "schemaVersion"),
                Arguments.of(PAID.replace("\"schemaVersion\":2", "\"schemaVersion\":1"), "schemaVersion"),
                Arguments.of(PAID.replace("\"schemaVersion\":2", "\"schemaVersion\":99"), "schemaVersion"),
                Arguments.of(PAID.replace("\"countryCode\":\"ru\",", ""), "countryCode"),
                Arguments.of(PAID.replace("\"ru\"", "null"), "countryCode"),
                Arguments.of(PAID.replace(",\"isFree\":false", ""), "isFree"),
                Arguments.of(PAID.replace("false", "null"), "isFree"),
                Arguments.of(PAID.replace("\"currency\":\"USD\",", ""), "currency"),
                Arguments.of(PAID.replace("\"USD\"", "null"), "currency"),
                Arguments.of(PAID.replace("\"USD\"", "\"\""), "currency"),
                Arguments.of(PAID.replace("\"USD\"", "\"   \""), "currency"));
    }
}
