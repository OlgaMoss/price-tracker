package io.github.solar.analytics.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.solar.analytics.validation.ProductPriceMessageValidator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Проверяет присутствие полей и переходный контекст без изменения DTO и без JPA. */
class ProductPriceMessageContextTest {

    private static final String LEGACY = "{\"externalId\":\"steam-220\",\"title\":\"Half-Life 2\",\"price\":12.340}";

    /** Проверяет ru/RUB только для старого формата и неизвестную бесплатность без мутации DTO. */
    @Test
    void shouldResolveLegacyDefaults_WhenAllNewFieldsAreAbsent() {
        // Given
        var message = deserialize(LEGACY);
        // When
        ProductPriceMessageValidator.validate(message);
        var context = ProductPriceMessageValidator.resolveContext(message);
        // Then
        assertThat(message.isLegacy()).isTrue();
        assertThat(context.countryCode()).isEqualTo("ru");
        assertThat(context.currency()).isEqualTo("RUB");
        assertThat(context.isFree()).isNull();
        assertThat(message.getCountryCode()).isNull();
        assertThat(message.getCurrency()).isNull();
        assertThat(message.getIsFree()).isNull();
        assertThat(message.getPrice()).isEqualByComparingTo("12.340");
    }

    /** Проверяет, что явный null каждого нового поля не маскируется под отсутствие. */
    @ParameterizedTest
    @ValueSource(strings = {"schemaVersion", "countryCode", "currency", "isFree"})
    void shouldRetainPresence_WhenNewFieldIsExplicitNull(String field) {
        // Given
        String json = LEGACY.substring(0, LEGACY.length() - 1) + ",\"" + field + "\":null}";
        // When
        var message = deserialize(json);
        // Then
        assertThat(message.isLegacy()).isFalse();
        assertThatThrownBy(() -> ProductPriceMessageValidator.validate(message))
                .hasMessageContaining("schemaVersion");
    }

    /** Проверяет запрет Jackson coercion для версии, страны, валюты и бесплатности. */
    @ParameterizedTest
    @ValueSource(strings = {
            "\"schemaVersion\":2.5", "\"schemaVersion\":\"2\"", "\"schemaVersion\":true",
            "\"isFree\":\"false\"", "\"isFree\":0", "\"countryCode\":12", "\"currency\":123"
    })
    void shouldRejectWrongJsonType_WhenNewFieldRequiresExactType(String field) {
        // Given
        String json = LEGACY.substring(0, LEGACY.length() - 1) + "," + field + "}";
        // When / Then — JSON type error отличается от бизнес-валидации содержимого.
        assertThatThrownBy(() -> deserialize(json)).isInstanceOf(org.apache.kafka.common.errors.SerializationException.class);
    }

    /** Проверяет, что служебные presence flags не входят в Kafka JSON. */
    @Test
    void shouldHidePresenceMetadata_WhenSerializingVersionTwo() throws Exception {
        // Given
        var message = deserialize("{\"externalId\":\"steam-220\",\"title\":\"Game\",\"price\":0.00,"
                + "\"schemaVersion\":2,\"countryCode\":\"us\",\"currency\":null,\"isFree\":true}");
        // When
        var tree = new ObjectMapper().readTree(new ObjectMapper().writeValueAsBytes(message));
        // Then
        assertThat(tree.size()).isEqualTo(8);
        assertThat(tree.has("legacy")).isFalse();
        assertThat(tree.has("schemaVersionPresent")).isFalse();
        assertThat(tree.has("currency")).isTrue();
        assertThat(tree.get("currency").isNull()).isTrue();
    }
}
