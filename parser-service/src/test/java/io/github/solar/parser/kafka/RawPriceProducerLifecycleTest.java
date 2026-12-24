package io.github.solar.parser.kafka;

import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.dto.SteamAppData;
import io.github.solar.parser.exception.PricePublishingException;
import io.github.solar.parser.mapper.SteamPriceMapper;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

/** INV-02. Повтор готовой публикации после подтверждения или ошибки Kafka. */
@ExtendWith(MockitoExtension.class)
class RawPriceProducerLifecycleTest {

    @Mock
    private KafkaTemplate<String, ProductPriceMessage> template;

    /** Снимает UUID в момент каждого send, пока повторный вызов не мог изменить общий DTO. */
    @ParameterizedTest(name = "firstSendFails = {0}")
    @ValueSource(booleans = {false, true})
    void shouldKeepObservationId_WhenSameMessageIsPublishedAgain(boolean firstSendFails) {
        // Given
        var game = new SteamAppData();
        game.setSteamAppId(570);
        game.setName("Dota 2");
        game.setCountryCode("us");
        game.setFree(true);
        var message = SteamPriceMapper.toProductPriceMessage(game).orElseThrow();
        UUID original = message.getEventId();
        assertThat(original).isNotNull();
        var producer = new RawPriceProducer(template, new SteamParserProperties());
        var sentIds = new ArrayList<UUID>();
        var failure = new IllegalStateException("Kafka confirmation failed");
        when(template.send(eq("raw-prices"), eq("steam-570:us"), any(ProductPriceMessage.class)))
                .thenAnswer(call -> {
                    sentIds.add(call.getArgument(2, ProductPriceMessage.class).getEventId());
                    var confirmation = new CompletableFuture<SendResult<String, ProductPriceMessage>>();
                    if (firstSendFails && sentIds.size() == 1) {
                        confirmation.completeExceptionally(failure);
                    } else {
                        confirmation.complete(null);
                    }
                    return confirmation;
                });

        // When
        if (firstSendFails) {
            assertThatThrownBy(() -> producer.publish(message))
                    .isInstanceOf(PricePublishingException.class).hasRootCause(failure);
        } else {
            producer.publish(message);
        }
        assertThat(message.getEventId()).isEqualTo(original);
        assertThat(sentIds).containsExactly(original);
        producer.publish(message);

        // Then
        assertThat(sentIds).containsExactly(original, original);
        assertThat(message.getEventId()).isEqualTo(original);
    }
}
