package io.github.solar.analytics.validation;

import io.github.solar.analytics.exception.InvalidProductPriceMessageException;
import io.github.solar.common.dto.ProductPriceMessage;

import java.math.BigDecimal;

/**
 * Проверяет входные данные аналитики до обращения к репозиториям, не изменяя Kafka DTO.
 */
public final class ProductPriceMessageValidator {

	private static final BigDecimal MAX_PRICE = new BigDecimal("99999999.99");
	private static final int REQUIRED_TEXT_MAX_LENGTH = 255;
	private static final int URL_MAX_LENGTH = 512;

	private ProductPriceMessageValidator() {
	}

	/**
	 * Проверяет обязательность полей, ограничения хранения и точность цены без округления.
	 *
	 * @param message входящее сообщение о цене
	 * @return проверенный контекст предложения
	 * @throws InvalidProductPriceMessageException если сообщение нарушает правила входных данных
	 */
	public static PriceContext validate(ProductPriceMessage message) {
		if (message == null) {
			throw new InvalidProductPriceMessageException("message", "сообщение обязательно");
		}

		validateText("externalId", message.getExternalId(), true, REQUIRED_TEXT_MAX_LENGTH);
		validateText("title", message.getTitle(), true, REQUIRED_TEXT_MAX_LENGTH);
		validatePrice(message.getPrice());
		validateText("url", message.getUrl(), false, URL_MAX_LENGTH);
		return resolveContext(message);
	}

	/**
	 * Проверяет идентификатор и контекст v2/v3 либо возвращает переходный ru/RUB для legacy.
	 * @param message сообщение после десериализации
	 * @return страна, валюта и достоверная либо неизвестная бесплатность
	 * @throws InvalidProductPriceMessageException при неполном или неподдерживаемом контексте
	 */
	public static PriceContext resolveContext(ProductPriceMessage message) {
		if (message == null) {
			throw new InvalidProductPriceMessageException("message", "сообщение обязательно");
		}
		if (message.isLegacy()) {
			return new PriceContext("ru", "RUB", null);
		}
		Integer version = message.getSchemaVersion();
		if (version != null && version != 2 && version != 3) {
			throw new InvalidProductPriceMessageException("schemaVersion", "поддерживаются версии 2 и 3");
		}
		if (Integer.valueOf(3).equals(version)) {
			if (message.getEventId() == null) {
				throw new InvalidProductPriceMessageException("eventId", "для версии 3 требуется UUID наблюдения");
			}
		} else if (message.isEventIdPresent() || message.getEventId() != null) {
			throw new InvalidProductPriceMessageException("eventId", "поле допустимо только в версии 3");
		}
		if (version == null) {
			throw new InvalidProductPriceMessageException("schemaVersion", "требуется версия 2 или 3");
		}
		String country = message.getCountryCode();
		if (country == null || !country.matches("[a-z]{2}")) {
			throw new InvalidProductPriceMessageException("countryCode", "требуется двухбуквенный код в нижнем регистре");
		}
		if (message.getIsFree() == null) {
			throw new InvalidProductPriceMessageException("isFree", "требуется явное true или false");
		}
		String currency = message.getCurrency();
		if (currency == null && !message.getIsFree()) {
			throw new InvalidProductPriceMessageException("currency", "валюта обязательна для платного наблюдения");
		}
		if (currency != null && !currency.matches("[A-Z]{3}")) {
			throw new InvalidProductPriceMessageException("currency", "требуется трёхбуквенный код валюты Steam");
		}
		if (message.getIsFree() && (message.getPrice() == null || message.getPrice().signum() != 0)) {
			throw new InvalidProductPriceMessageException("price", "бесплатное наблюдение требует цену 0.00");
		}
		return new PriceContext(country, currency, message.getIsFree());
	}

	/** Проверенный контекст контракта; null isFree означает неизвестную бесплатность legacy. */
	public record PriceContext(String countryCode, String currency, Boolean isFree) {
	}

	private static void validateText(String field, String value, boolean required, int maxLength) {
		if (value == null) {
			if (required) {
				throw new InvalidProductPriceMessageException(field, "поле обязательно");
			}
			return;
		}
		if (required && value.isBlank()) {
			throw new InvalidProductPriceMessageException(field, "поле не должно быть пустым или состоять из пробелов");
		}
		if (value.codePointCount(0, value.length()) > maxLength) {
			throw new InvalidProductPriceMessageException(field, "длина не должна превышать " + maxLength + " символов");
		}
		if (value.indexOf('\0') >= 0) {
			throw new InvalidProductPriceMessageException(field, "поле не должно содержать символ NUL");
		}
		// codePoints() объединяет корректные пары, оставляя в этом диапазоне только непарные суррогаты.
		if (value.codePoints().anyMatch(cp -> cp >= Character.MIN_SURROGATE && cp <= Character.MAX_SURROGATE)) {
			throw new InvalidProductPriceMessageException(field, "некорректная последовательность UTF-16");
		}
	}

	private static void validatePrice(BigDecimal price) {
		if (price == null) {
			throw new InvalidProductPriceMessageException("price", "цена обязательна");
		}
		if (price.compareTo(BigDecimal.ZERO) < 0 || price.compareTo(MAX_PRICE) > 0) {
			throw new InvalidProductPriceMessageException("price", "цена должна быть от 0 до 99999999.99");
		}
		// Масштаб исходного значения может превышать 2 только за счёт завершающих нулей.
		if (price.stripTrailingZeros().scale() > 2) {
			throw new InvalidProductPriceMessageException("price", "цена должна представляться с масштабом 2 без округления");
		}
	}
}
