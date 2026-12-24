package io.github.solar.analytics.kafka;

import io.github.solar.analytics.exception.EventContentConflictException;
import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import io.github.solar.analytics.exception.KafkaMessageProcessingException;
import io.github.solar.analytics.service.PriceAnalysisService;
import io.github.solar.common.dto.ProductPriceMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer сырых цен из настроенного топика.
 * Делегирует бизнес-логику анализа сервису {@link PriceAnalysisService}.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class ProductPriceConsumer {

	private final PriceAnalysisService priceAnalysisService;

	/**
	 * Обрабатывает входящее сообщение о цене товара.
	 *
	 * @param record запись Kafka с фактическими координатами доставки
	 */
	@KafkaListener(topics = "${analytics.kafka.raw-prices-topic}")
	public void listenProductPrices(ConsumerRecord<String, ProductPriceMessage> record) {
		ProductPriceMessage message = record.value();
		String externalId = message == null ? null : message.getExternalId();
		try {
			log.info("Kafka consumer принял сообщение: externalId={}", externalId);
			priceAnalysisService.analyzePrice(message, record.topic(), record.partition(), record.offset());
		} catch (EventContentConflictException e) {
			log.error("Конфликт содержимого наблюдения: externalId={}", externalId, e);
			throw e;
		} catch (InvalidProductPriceMessageException e) {
			log.error("Некорректное сообщение из Kafka: externalId={}, field={}", externalId, e.getField(), e);
			throw e;
		} catch (Exception e) {
			log.error("Ошибка при обработке сообщения из Kafka: externalId={}", externalId, e);
			throw new KafkaMessageProcessingException(
					"Не удалось обработать сообщение для externalId=" + externalId, e);
		}
	}
}
