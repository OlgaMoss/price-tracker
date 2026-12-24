package io.github.solar.analytics.kafka;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import io.github.solar.analytics.validation.ProductPriceMessageValidator;
import io.github.solar.analytics.validation.ProductPriceMessageValidator.PriceContext;
import io.github.solar.common.dto.ProductPriceMessage;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.Map;
import java.util.stream.Stream;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Проверяет идентичность наблюдения в JSON v3 и совместимость с двумя предыдущими форматами. */
class ProductPriceV3ContractTest {

    private static final String BASE = """
            "externalId":"steam-220","title":"Half-Life 2","price":0.00,"url":"https://store.steampowered.com/app/220"
            """.strip();
    private static final String CONTEXT = """
            "countryCode":"us","currency":"USD","isFree":false
            """.strip();
    private static final String ID = "b59c035d-a54d-44cc-bf30-70acd86be832";
    private static final String EVENT = "\"eventId\":\"" + ID + "\"";
    private static final String V2 = "\"schemaVersion\":2," + CONTEXT;
    private static final String V3 = "\"schemaVersion\":3," + CONTEXT;

    /** Собирает literal JSON без DTO, сохраняя отличие отсутствующего поля от явного null. */
    private static String fixture(String fields) {
        return "{" + BASE + (fields.isEmpty() ? "" : "," + fields) + "}";
    }

    /** Проверяет поддержку v3 независимо от наличия дополнительных полей. */
    @ParameterizedTest
    @ValueSource(strings = {"", ",\"futureField\":{\"value\":1}"})
    void shouldAcceptV3_WhenEventIdIsValid(String extra) {
        // Given
        var message = deserialize(fixture(V3 + "," + EVENT + extra));
        // When
        var context = ProductPriceMessageValidator.validate(message);
        // Then
        assertThat(message.getSchemaVersion()).isEqualTo(3);
        assertThat(context).isEqualTo(new PriceContext("us", "USD", false));
    }

    /** Проверяет исходный UUID в байтах и после чтения через type header либо default type. */
    @ParameterizedTest(name = "type headers = {0}")
    @ValueSource(booleans = {true, false})
    void shouldPreserveEventId_WhenKafkaJsonRoundTrips(boolean withHeaders) throws Exception {
        // Given
        var message = deserialize(fixture(V3 + "," + EVENT));
        var headers = new RecordHeaders();
        var mapper = new ObjectMapper();
        try (var serializer = new JsonSerializer<ProductPriceMessage>()) {
            serializer.configure(Map.of(JsonSerializer.ADD_TYPE_INFO_HEADERS, withHeaders), false);
            // When
            byte[] bytes = serializer.serialize("raw-prices", headers, message);
            boolean hasType = headers.lastHeader("__TypeId__") != null;
            var restored = deserialize(headers, bytes);
            // Then
            assertThat(hasType).isEqualTo(withHeaders);
            assertThat(mapper.readTree(bytes).path("eventId").textValue()).isEqualTo(ID);
            assertThat(mapper.valueToTree(restored).path("eventId").textValue()).isEqualTo(ID);
        }
    }

    /** Проверяет конкретное поле отказа, включая запрет смешивания старых форматов с eventId. */
    @ParameterizedTest(name = "{0} → {1}")
    @MethodSource("invalidFields")
    void shouldRejectMessage_WhenContractFieldIsInvalid(String fields, String field) {
        // Given
        var message = deserialize(fixture(fields));
        // When
        Throwable failure = catchThrowable(() -> ProductPriceMessageValidator.validate(message));
        // Then
        assertThat(failure).isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                error -> assertThat(error.getField()).isEqualTo(field));
    }

    /** Раздельные случаи отсутствия, явного null и значения в неподходящей версии. */
    private static Stream<Arguments> invalidFields() {
        return Stream.of(
                Arguments.of(V3, "eventId"),
                Arguments.of(V3 + ",\"eventId\":null", "eventId"),
                Arguments.of(EVENT, "eventId"),
                Arguments.of("\"eventId\":null", "eventId"),
                Arguments.of(V2 + "," + EVENT, "eventId"),
                Arguments.of(V2 + ",\"eventId\":null", "eventId"),
                Arguments.of("\"schemaVersion\":99," + CONTEXT + "," + EVENT, "schemaVersion"),
                Arguments.of(V3.replace("\"countryCode\":\"us\",", "") + "," + EVENT, "countryCode"),
                Arguments.of(V3.replace("\"currency\":\"USD\",", "") + "," + EVENT, "currency"),
                Arguments.of(V3.replace(",\"isFree\":false", "") + "," + EVENT, "isFree"));
    }

    /** Повреждённый UUID может отклонить Jackson либо валидатор, но причиной должен быть eventId. */
    @Test
    void shouldRejectEventId_WhenUuidIsMalformed() {
        // Given
        String json = fixture(V3 + ",\"eventId\":\"not-a-uuid\"");
        // When
        Throwable failure = catchThrowable(() -> ProductPriceMessageValidator.validate(deserialize(json)));
        // Then
        if (failure instanceof SerializationException) {
            assertThat(failure.getCause()).isInstanceOfSatisfying(JsonMappingException.class,
                    error -> assertThat(error.getPath()).extracting(JsonMappingException.Reference::getFieldName)
                            .contains("eventId"));
        } else {
            assertThat(failure).isInstanceOfSatisfying(InvalidProductPriceMessageException.class,
                    error -> assertThat(error.getField()).isEqualTo("eventId"));
        }
    }

    /** Сохраняет legacy defaults и явный контекст v2 без идентификатора наблюдения. */
    @ParameterizedTest
    @MethodSource("previousFormats")
    void shouldPreserveContext_WhenPreviousFormatHasNoEventId(String fields, PriceContext expected) {
        // Given
        var message = deserialize(fixture(fields));
        // When
        var context = ProductPriceMessageValidator.validate(message);
        // Then
        assertThat(context).isEqualTo(expected);
    }

    /** Старые сообщения различаются контекстом, хотя оба не содержат eventId. */
    private static Stream<Arguments> previousFormats() {
        return Stream.of(
                Arguments.of("", new PriceContext("ru", "RUB", null)),
                Arguments.of(V2, new PriceContext("us", "USD", false)));
    }

    /** Нулевая цена допускает как бесплатную игру без валюты, так и платное предложение. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldPreserveExplicitFreeFlag_WhenV3PriceIsZero(boolean free) {
        // Given
        String fields = free ? V3.replace("\"USD\"", "null").replace("false", "true") : V3;
        var message = deserialize(fixture(fields + "," + EVENT));
        // When
        var context = ProductPriceMessageValidator.validate(message);
        // Then
        assertThat(message.getPrice()).isEqualByComparingTo("0.00");
        assertThat(context).isEqualTo(new PriceContext("us", free ? null : "USD", free));
    }
}
