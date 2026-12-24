package io.github.solar.analytics.service;

import io.github.solar.analytics.entity.PriceHistory;
import io.github.solar.analytics.entity.Product;
import io.github.solar.analytics.mapper.ProductMapper;
import io.github.solar.analytics.repository.PriceHistoryRepository;
import io.github.solar.analytics.repository.ProductRepository;
import io.github.solar.analytics.validation.ProductPriceMessageValidator;
import io.github.solar.analytics.validation.ProductPriceMessageValidator.PriceContext;
import io.github.solar.common.dto.ProductPriceMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Objects;

/**
 * Ведёт историю предложений по странам и определяет снижение цены внутри одной последовательности.
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class PriceAnalysisService {

	private final ProductRepository productRepository;
	private final PriceHistoryRepository priceHistoryRepository;
	private final PriceObservationRegistry registry;

	/**
	 * Проверяет наблюдение и регистрирует его в одной транзакции с изменениями товара и истории.
	 * Для v3 идентичность EVENT задаёт валидный eventId независимо от координат доставки.
	 * Для legacy и v2 идентичность RECORD требует всех трёх исходных координат Kafka.
	 * Совпадающий дубль (DUPLICATE) завершается успешно без повторного применения бизнес-правил.
	 *
	 * @param message сообщение о цене из Kafka
	 * @param topic непустое имя исходного топика для legacy и v2
	 * @param partition неотрицательный номер исходного раздела для legacy и v2
	 * @param offset неотрицательное смещение исходной записи для legacy и v2
	 * @return идентичность как нового наблюдения, так и успешно распознанного дубля
	 * @throws io.github.solar.analytics.exception.InvalidProductPriceMessageException при нарушении контракта
	 *         сообщения или отсутствии корректных обязательных координат
	 * @throws io.github.solar.analytics.exception.EventContentConflictException если для одной идентичности
	 *         различается бизнес-содержимое
	 * @throws io.github.solar.analytics.exception.UnsupportedFingerprintVersionException если версия
	 *         отпечатка в маркере не поддерживается
	 * @throws org.springframework.dao.DataAccessException при ошибке доступа к данным
	 * @throws org.springframework.transaction.TransactionException при ошибке управления транзакцией
	 */
	@Transactional
	public ObservationIdentity analyzePrice(ProductPriceMessage message, String topic, Integer partition, Long offset) {
		PriceContext context = ProductPriceMessageValidator.validate(message);
		ObservationIdentity identity = message.getEventId() != null
				? new ObservationIdentity.Event(message.getEventId())
				: new ObservationIdentity.Record(topic, partition, offset);
		applyIfNew(identity, message, context);
		return identity;
	}

	/**
	 * Внутренний вызов без Kafka metadata. Для v3 регистрация обязательна и здесь.
	 * Анализ legacy/v2 без координат неидемпотентен и предназначен для проверок бизнес-логики.
	 * Kafka listener использует только публичный метод с координатами.
	 */
	@Transactional
	void analyzePrice(ProductPriceMessage message) {
		PriceContext context = ProductPriceMessageValidator.validate(message);
		if (message.getEventId() == null) {
			applyPrice(message, context);
		} else {
			applyIfNew(new ObservationIdentity.Event(message.getEventId()), message, context);
		}
	}

	private void applyIfNew(ObservationIdentity identity, ProductPriceMessage message, PriceContext context) {
		if (registry.registerIfNew(identity, message, context)) {
			applyPrice(message, context);
		}
	}

	/** Создаёт или обновляет предложение и фиксирует изменения в истории. */
	private void applyPrice(ProductPriceMessage message, PriceContext context) {
		log.info("Получены данные для анализа: externalId={}, country={}, price={}, currency={}",
				message.getExternalId(), context.countryCode(), message.getPrice(), context.currency());

		productRepository.findByExternalIdAndCountryCode(message.getExternalId(), context.countryCode())
				.ifPresentOrElse(product -> updateExistingProduct(product, message, context),
						() -> saveWithHistory(ProductMapper.toNewProduct(message, context)));
	}

	private void updateExistingProduct(Product product, ProductPriceMessage message, PriceContext context) {
		boolean sequenceChanged = !Objects.equals(product.getCurrentCurrency(), context.currency())
				|| !Objects.equals(product.getCurrentIsFree(), context.isFree());
		if (sequenceChanged) {
			product.setCurrencySequence(product.getCurrencySequence() + 1);
			product.setCurrentCurrency(context.currency());
			product.setCurrentIsFree(context.isFree());
		} else {
			int comparison = message.getPrice().compareTo(product.getCurrentPrice());
			if (comparison == 0) {
				return;
			}
			if (comparison < 0 && Boolean.FALSE.equals(context.isFree()) && context.currency() != null) {
				log.info("Цена упала: externalId={}, country={}, currency={}, oldPrice={}, newPrice={}",
						product.getExternalId(), context.countryCode(), context.currency(),
						product.getCurrentPrice(), message.getPrice());
				// TODO: публикация события в топик price-drops для notification-service
			}
		}

		product.setCurrentPrice(message.getPrice());
		product.setUpdatedAt(LocalDateTime.now());
		saveWithHistory(product);
	}

	private void saveWithHistory(Product product) {
		Product saved = productRepository.save(product);
		PriceHistory history = PriceHistory.builder()
				.product(saved)
				.price(saved.getCurrentPrice())
				.currency(saved.getCurrentCurrency())
				.isFree(saved.getCurrentIsFree())
				.currencySequence(saved.getCurrencySequence())
				.checkedAt(LocalDateTime.now())
				.build();
		priceHistoryRepository.save(history);
	}
}
