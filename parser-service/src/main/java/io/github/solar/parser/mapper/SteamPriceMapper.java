package io.github.solar.parser.mapper;

import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.dto.SteamAppData;
import io.github.solar.parser.dto.SteamPriceOverview;
import io.github.solar.parser.exception.IncompleteSteamPriceException;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

/**
 * Маппер ответа Steam Store API в Kafka-сообщение {@link ProductPriceMessage}.
 */
public final class SteamPriceMapper {

	private static final String STEAM_STORE_URL_TEMPLATE = "https://store.steampowered.com/app/%d";
	private static final String EXTERNAL_ID_TEMPLATE = "steam-%d";

	private SteamPriceMapper() {
	}

	/**
	 * Преобразует данные приложения Steam в сообщение для топика {@code raw-prices}.
	 *
	 * @param appData данные Steam и локальный контекст страны фактического запроса
	 * @return сообщение о цене или пустой результат, если нет данных приложения или его ID
	 * @throws IncompleteSteamPriceException если отсутствует is_free либо неполна денежная цена или валюта
	 */
	public static Optional<ProductPriceMessage> toProductPriceMessage(SteamAppData appData) {
		if (appData == null || appData.getSteamAppId() == null) {
			return Optional.empty();
		}

		if (appData.getFree() == null) {
			throw new IncompleteSteamPriceException("Отсутствует или равно null поле is_free");
		}
		BigDecimal price = resolvePrice(appData);
		String currency = appData.getPriceOverview() == null ? null : appData.getPriceOverview().getCurrency();
		if (currency == null && !appData.getFree()) {
			throw new IncompleteSteamPriceException("Отсутствует или равно null поле price_overview.currency");
		}
		if (currency != null && !currency.matches("[A-Z]{3}")) {
			throw new IncompleteSteamPriceException("Некорректное поле price_overview.currency");
		}

		int appId = appData.getSteamAppId();
		return Optional.of(ProductPriceMessage.builder()
				.externalId(EXTERNAL_ID_TEMPLATE.formatted(appId))
				.schemaVersion(3)
				.eventId(UUID.randomUUID())
				.countryCode(appData.getCountryCode())
				.currency(currency)
				.isFree(appData.getFree())
				.title(appData.getName())
				.price(price)
				.url(STEAM_STORE_URL_TEMPLATE.formatted(appId))
				.build());
	}

	private static BigDecimal resolvePrice(SteamAppData appData) {
		if (Boolean.TRUE.equals(appData.getFree())) {
			return BigDecimal.ZERO.setScale(2);
		}

		SteamPriceOverview overview = appData.getPriceOverview();
		if (overview == null) {
			throw new IncompleteSteamPriceException("Отсутствует или равен null блок price_overview");
		}
		if (overview.getFinalPrice() == null) {
			throw new IncompleteSteamPriceException("Отсутствует или равно null поле price_overview.final");
		}

		// Steam передаёт сотые доли денежной единицы; валюта сохраняется отдельно.
		if (overview.getFinalPrice() < 0) {
			throw new IncompleteSteamPriceException("Отрицательное поле price_overview.final");
		}
		return BigDecimal.valueOf(overview.getFinalPrice(), 2);
	}
}
