package io.github.solar.analytics.kafka;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.solar.common.dto.ProductPriceMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.SerializationUtils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static io.github.solar.analytics.kafka.ProductPriceJsonTestSupport.deserialize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Проверяет диагностические сообщения на трёх границах обработки повреждённого eventId. */
class EventIdDiagnosticsTest {

    private static final String INVALID = "untrusted-value-42";
    private static final String ID = "00000000-0000-4000-8000-000000000001";

    /** Некорректный текст отклоняется именно на поле eventId. */
    @Test
    void shouldRejectInvalidId_WhenKafkaDelegateReadsPayload() {
        // Given
        String json = payload(INVALID);
        // When
        var failure = catchThrowable(() -> deserialize(json));
        // Then
        assertThat(failure).isInstanceOf(SerializationException.class);
        assertThat(failure.getCause()).isInstanceOfSatisfying(JsonMappingException.class,
                e -> assertThat(e.getPath()).extracting(JsonMappingException.Reference::getFieldName).contains("eventId"));
    }

    /** Проверяет сообщение Jackson и корневую причину до добавления Kafka-обёрток. */
    @Test
    void shouldHideInput_WhenJacksonMapsInvalidId() {
        // Given
        var mapper = new ObjectMapper();
        // When
        var failure = catchThrowable(() -> mapper.readValue(payload(INVALID), ProductPriceMessage.class));
        // Then
        assertThat(failure).isInstanceOf(JsonMappingException.class);
        assertSafe(failure);
    }

    /** Безопасность верхнего сообщения не компенсирует утечку во вложенной причине. */
    @Test
    void shouldHideInput_WhenKafkaDelegateWrapsMappingFailure() {
        // Given
        String json = payload(INVALID);
        // When
        var failure = catchThrowable(() -> deserialize(json));
        // Then
        assertThat(failure).isInstanceOf(SerializationException.class);
        assertSafe(failure);
    }

    /** Восстанавливает исключение из настоящего error header штатными средствами Spring Kafka. */
    @Test
    void shouldHideInput_WhenHandlerRestoresExceptionFromHeaders() {
        // Given
        var record = new ConsumerRecord<String, ProductPriceMessage>("raw-prices", 0, 1L, "key", null);
        byte[] payload = payload(INVALID).getBytes(StandardCharsets.UTF_8);
        // When
        try (var reader = reader()) {
            assertThat(reader.deserialize(record.topic(), record.headers(), payload)).isNull();
        }
        var failure = SerializationUtils.getExceptionFromHeader(record,
                KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, new LogAccessor(getClass()));
        // Then — исходные байты хранятся отдельно от текста диагностики.
        assertThat(failure).isNotNull().hasCauseInstanceOf(SerializationException.class);
        assertThat(failure.getData()).isEqualTo(payload);
        assertSafe(failure);
    }

    /** Корректный идентификатор проходит тот же путь без error header. */
    @Test
    void shouldPreserveUuid_WhenPayloadIsValid() {
        // Given
        var headers = new RecordHeaders();
        // When
        try (var reader = reader()) {
            var message = reader.deserialize("raw-prices", headers, payload(ID).getBytes(StandardCharsets.UTF_8));
            // Then
            assertThat(message.getEventId()).isEqualTo(UUID.fromString(ID));
            assertThat(headers.lastHeader(KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER)).isNull();
        }
    }

    /** Сверяет каждое диагностическое сообщение независимо от числа обёрток. */
    private static void assertSafe(Throwable failure) {
        var leaks = new ArrayList<String>();
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (String.valueOf(cause.getMessage()).contains(INVALID)) {
                leaks.add(cause.getClass().getName());
            }
        }
        assertThat(leaks).as("Исключения, включившие непроверенный eventId в диагностику").isEmpty();
    }

    /** Применяет свойства consumer и выбор delegate из application.yaml. */
    private static ErrorHandlingDeserializer<ProductPriceMessage> reader() {
        var yaml = new YamlPropertiesFactoryBean();
        yaml.setResources(new ClassPathResource("application.yaml"));
        var properties = yaml.getObject();
        assertThat(properties).isNotNull();
        assertThat(properties.getProperty("spring.kafka.consumer.value-deserializer"))
                .isEqualTo(ErrorHandlingDeserializer.class.getName());
        String prefix = "spring.kafka.consumer.properties.";
        Map<String, Object> config = new HashMap<>();
        properties.forEach((name, value) -> {
            if (name.toString().startsWith(prefix)) {
                config.put(name.toString().substring(prefix.length()), value);
            }
        });
        var reader = new ErrorHandlingDeserializer<ProductPriceMessage>();
        reader.configure(config, false);
        return reader;
    }

    /** Тестовые входные значения не содержат реальных секретов. */
    private static String payload(String id) {
        return """
                {"schemaVersion":3,"eventId":"%s","countryCode":"ru","currency":"RUB","isFree":false,
                 "price":10,"externalId":"220","title":"Game"}
                """.formatted(id);
    }
}
