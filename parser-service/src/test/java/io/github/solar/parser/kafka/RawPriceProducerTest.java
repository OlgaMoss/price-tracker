package io.github.solar.parser.kafka;

import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.exception.PricePublishingException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты сохранения причины и interrupt flag на границе Kafka producer.
 */
@ExtendWith(MockitoExtension.class)
class RawPriceProducerTest {

	@Mock
	private KafkaTemplate<String, ProductPriceMessage> kafkaTemplate;

	@Mock
	private CompletableFuture<SendResult<String, ProductPriceMessage>> confirmation;

	/**
	 * Проверяет восстановление flag самим producer после прерывания ожидания подтверждения.
	 */
	@Test
	void shouldRestoreInterruptFlag_WhenConfirmationWaitIsInterrupted() throws Exception {
		// Given — get выбрасывает InterruptedException с уже сброшенным interrupt flag
		var message = ProductPriceMessage.builder().externalId("steam-220").schemaVersion(2).countryCode("ru").currency("RUB").isFree(false).build();
		var producer = new RawPriceProducer(kafkaTemplate, new SteamParserProperties());
		var interruption = new InterruptedException("Kafka confirmation interrupted");
		when(kafkaTemplate.send("raw-prices", "steam-220:ru", message)).thenReturn(confirmation);
		when(confirmation.get()).thenThrow(interruption);

		try {
			// When — producer должен сохранить исходное прерывание в custom exception
			Throwable error = catchThrowable(() -> producer.publish(message));

			// Then — flag восстановлен до передачи управления вызывающему коду
			assertThat(error).isInstanceOf(PricePublishingException.class).hasCause(interruption);
			assertThat(Thread.currentThread().isInterrupted()).isTrue();
			verify(kafkaTemplate).send("raw-prices", "steam-220:ru", message);
		} finally {
			// Прерывание тестового потока не должно влиять на следующие тесты JUnit.
			Thread.interrupted();
		}
	}

	/**
	 * Проверяет, что обычный отказ Kafka не устанавливает interrupt flag.
	 */
	@Test
	void shouldPreserveKafkaFailureWithoutInterrupt_WhenConfirmationFails() throws Exception {
		// Given — подтверждение завершилось обычной технической ошибкой
		var message = ProductPriceMessage.builder().externalId("steam-220").schemaVersion(2).countryCode("ru").currency("RUB").isFree(false).build();
		var producer = new RawPriceProducer(kafkaTemplate, new SteamParserProperties());
		var failure = new ExecutionException(new IllegalStateException("Kafka unavailable"));
		when(kafkaTemplate.send("raw-prices", "steam-220:ru", message)).thenReturn(confirmation);
		when(confirmation.get()).thenThrow(failure);

		// When — публикация завершается ошибкой
		Throwable error = catchThrowable(() -> producer.publish(message));

		// Then — исходная причина сохранена, прерывание не синтезируется
		assertThat(error).isInstanceOf(PricePublishingException.class).hasCause(failure);
		assertThat(Thread.currentThread().isInterrupted()).isFalse();
	}
}
