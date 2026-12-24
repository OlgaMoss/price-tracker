package io.github.solar.common.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonPOJOBuilder;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.EqualsAndHashCode;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Контракт raw-prices. Jackson builder сохраняет присутствие новых полей, включая явный null.
 * Признаки присутствия не входят в JSON и бизнес-равенство сообщения.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@JsonDeserialize(builder = ProductPriceMessage.ProductPriceMessageBuilder.class)
@JsonIgnoreProperties(ignoreUnknown = true, value = {
        "schemaVersionPresent", "countryCodePresent", "currencyPresent", "freePresent", "eventIdPresent"
})
public class ProductPriceMessage {

    private String externalId;
    private String title;
    private BigDecimal price;
    private String url;
    private Integer schemaVersion;
    private String countryCode;
    private String currency;
    private Boolean isFree;
    // При сериализации v2 нельзя добавлять запрещённое поле eventId даже со значением null.
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private UUID eventId;

    @JsonIgnore
    @EqualsAndHashCode.Exclude
    private boolean eventIdPresent;

    @JsonIgnore
    @EqualsAndHashCode.Exclude
    private boolean schemaVersionPresent;
    @JsonIgnore
    @EqualsAndHashCode.Exclude
    private boolean countryCodePresent;
    @JsonIgnore
    @EqualsAndHashCode.Exclude
    private boolean currencyPresent;
    @JsonIgnore
    @EqualsAndHashCode.Exclude
    private boolean freePresent;

    /**
     * Отличает старый формат от частичного нового, не подменяя значения по умолчанию.
     * @return true только при отсутствии всех новых полей
     */
    @JsonIgnore
    public boolean isLegacy() {
        return !eventIdPresent && eventId == null
                && !schemaVersionPresent && !countryCodePresent && !currencyPresent && !freePresent
                && schemaVersion == null && countryCode == null && currency == null && isFree == null;
    }

    /** Builder фиксирует вызов отдельно от значения: null не равен отсутствующему полю. */
    @JsonPOJOBuilder(withPrefix = "")
    @JsonIgnoreProperties(ignoreUnknown = true, value = {
            "schemaVersionPresent", "countryCodePresent", "currencyPresent", "freePresent", "eventIdPresent"
    })
    public static class ProductPriceMessageBuilder {

        // Проверяем формат до UUID.fromString, поскольку его исключение может содержать исходную строку.
        private static final Pattern UUID_PATTERN = Pattern.compile(
                "[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}", Pattern.CASE_INSENSITIVE);

        @JsonSetter("eventId")
        private ProductPriceMessageBuilder readEventId(JsonNode value) {
            String text = readText(value, "eventId");
            if (text == null) {
                return eventId(null);
            }
            if (!UUID_PATTERN.matcher(text).matches()) {
                throw new IllegalArgumentException("eventId: требуется UUID в формате 8-4-4-4-12");
            }
            return eventId(UUID.fromString(text));
        }

        /**
         * Фиксирует присутствие идентификатора независимо от его значения.
         * @param value UUID наблюдения или явный null
         * @return builder с отмеченным присутствием поля
         */
        public ProductPriceMessageBuilder eventId(UUID value) {
            this.eventId = value;
            this.eventIdPresent = true;
            return this;
        }

        // JsonNode не позволяет Jackson превратить 2.5 в 2, строку в boolean или число в строку.
        @JsonSetter("schemaVersion")
        private ProductPriceMessageBuilder readSchemaVersion(JsonNode value) {
            if (!value.isNull() && (!value.isIntegralNumber() || !value.canConvertToInt())) {
                throw new IllegalArgumentException("schemaVersion: требуется целое число");
            }
            return schemaVersion(value.isNull() ? null : value.intValue());
        }

        @JsonSetter("countryCode")
        private ProductPriceMessageBuilder readCountryCode(JsonNode value) {
            return countryCode(readText(value, "countryCode"));
        }

        @JsonSetter("currency")
        private ProductPriceMessageBuilder readCurrency(JsonNode value) {
            return currency(readText(value, "currency"));
        }

        @JsonSetter("isFree")
        private ProductPriceMessageBuilder readIsFree(JsonNode value) {
            if (!value.isNull() && !value.isBoolean()) {
                throw new IllegalArgumentException("isFree: требуется boolean");
            }
            return isFree(value.isNull() ? null : value.booleanValue());
        }

        private static String readText(JsonNode value, String field) {
            if (!value.isNull() && !value.isTextual()) {
                throw new IllegalArgumentException(field + ": требуется строка");
            }
            return value.isNull() ? null : value.textValue();
        }

        /**
         * Фиксирует значение и присутствие поля.
         * @param value версия из JSON или producer
         * @return builder с отмеченным присутствием
         */
        public ProductPriceMessageBuilder schemaVersion(Integer value) {
            this.schemaVersion = value;
            this.schemaVersionPresent = true;
            return this;
        }

        /**
         * Фиксирует значение и присутствие поля.
         * @param value страна запроса
         * @return builder с отмеченным присутствием
         */
        public ProductPriceMessageBuilder countryCode(String value) {
            this.countryCode = value;
            this.countryCodePresent = true;
            return this;
        }

        /**
         * Фиксирует значение и присутствие поля.
         * @param value валюта Steam, включая явный null
         * @return builder с отмеченным присутствием
         */
        public ProductPriceMessageBuilder currency(String value) {
            this.currency = value;
            this.currencyPresent = true;
            return this;
        }

        /**
         * Фиксирует значение и присутствие поля.
         * @param value явная бесплатность
         * @return builder с отмеченным присутствием
         */
        public ProductPriceMessageBuilder isFree(Boolean value) {
            this.isFree = value;
            this.freePresent = true;
            return this;
        }
    }
}
