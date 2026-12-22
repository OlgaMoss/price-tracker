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

	/**
	 * Анализирует входящее сообщение о цене: создаёт товар или обновляет существующий,
	 * фиксирует историю при изменении цены, валюты или бесплатности.
	 *
	 * @param message сырое сообщение из топика {@code raw-prices}
	 */
	@Transactional
	public void analyzePrice(ProductPriceMessage message) {
		PriceContext context = ProductPriceMessageValidator.validate(message);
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
