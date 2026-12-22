package io.github.solar.analytics.mapper;

import io.github.solar.analytics.entity.Product;
import io.github.solar.analytics.validation.ProductPriceMessageValidator.PriceContext;
import io.github.solar.common.dto.ProductPriceMessage;

import java.time.LocalDateTime;

/**
 * Маппер для преобразования Kafka-сообщений в JPA-сущности товара.
 */
public final class ProductMapper {

	private ProductMapper() {
	}

	/**
	 * Создаёт новую сущность товара из входящего сообщения о цене.
	 *
	 * @param message сообщение из топика {@code raw-prices}
	 * @param context проверенный контекст предложения
	 * @return новая сущность {@link Product} без идентификатора БД
	 */
	public static Product toNewProduct(ProductPriceMessage message, PriceContext context) {
		return Product.builder()
				.externalId(message.getExternalId())
				.countryCode(context.countryCode())
				.title(message.getTitle())
				.currentCurrency(context.currency())
				.currentIsFree(context.isFree())
				.currencySequence(1L)
				.currentPrice(message.getPrice())
				.url(message.getUrl())
				.updatedAt(LocalDateTime.now())
				.build();
	}
}
