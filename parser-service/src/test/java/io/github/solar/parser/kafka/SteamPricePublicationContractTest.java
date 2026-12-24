package io.github.solar.parser.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.dto.SteamAppData;
import io.github.solar.parser.mapper.SteamPriceMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Проверяет версию, идентичность и ключ публикации результата Steam mapper. */
@ExtendWith(MockitoExtension.class)
class SteamPricePublicationContractTest {

    @Mock
    private KafkaTemplate<String, ProductPriceMessage> template;

    /** Подготавливает бесплатную игру с явной страной фактического запроса. */
    private static SteamAppData game() {
        var game = new SteamAppData();
        game.setSteamAppId(570);
        game.setName("Dota 2");
        game.setCountryCode("us");
        game.setFree(true);
        return game;
    }

    /** Новое наблюдение должно сразу использовать v3. */
    @Test
    void shouldUseV3_WhenSteamObservationIsMapped() {
        // Given
        var data = game();
        // When
        var message = SteamPriceMapper.toProductPriceMessage(data).orElseThrow();
        // Then
        assertThat(message.getSchemaVersion()).isEqualTo(3);
    }

    /** Проверяет каноническую строку UUID в JSON, который отправляется в Kafka. */
    @Test
    void shouldIncludeUuid_WhenMappedObservationIsSerialized() throws Exception {
        // Given
        var message = SteamPriceMapper.toProductPriceMessage(game()).orElseThrow();
        try (var serializer = new JsonSerializer<ProductPriceMessage>()) {
            // When
            byte[] payload = serializer.serialize("raw-prices", message);
            // Then
            String id = new ObjectMapper().readTree(payload).path("eventId").textValue();
            assertThat(id).as("eventId").isNotBlank();
            assertThat(UUID.fromString(id).toString()).isEqualToIgnoringCase(id);
        }
    }

    /** Идентификатор наблюдения не должен заменять ключ предложения. */
    @Test
    void shouldKeepOfferKey_WhenMappedObservationIsPublished() {
        // Given
        var message = SteamPriceMapper.toProductPriceMessage(game()).orElseThrow();
        var producer = new RawPriceProducer(template, new SteamParserProperties());
        when(template.send("raw-prices", "steam-570:us", message)).thenReturn(CompletableFuture.completedFuture(null));
        // When
        producer.publish(message);
        // Then
        verify(template).send("raw-prices", "steam-570:us", message);
    }
}
