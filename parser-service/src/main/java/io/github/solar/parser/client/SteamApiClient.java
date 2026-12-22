package io.github.solar.parser.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonProcessingException;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.dto.SteamAppData;
import io.github.solar.parser.exception.SteamApiException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;

import java.util.Optional;

/**
 * HTTP-клиент для запросов к Steam Store API ({@code /api/appdetails}).
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class SteamApiClient {

	private final SteamHttpRetryExecutor retryExecutor;
	private final ObjectMapper objectMapper;
	private final SteamParserProperties properties;

	/**
	 * Загружает детали приложения Steam по идентификатору.
	 *
	 * @param appId идентификатор приложения в Steam
	 * @return данные приложения или пустой результат только при явном success=false
	 * @throws SteamApiException при HTTP-ошибке, некорректном JSON или отсутствии обязательных данных ответа
	 */
	public Optional<SteamAppData> fetchAppDetails(int appId) {
		String countryCode = properties.getCountryCode();
		if (countryCode == null || !countryCode.matches("[a-z]{2}")) {
			throw new SteamApiException("Некорректный countryCode для appId=" + appId);
		}
		String url = "%s?appids=%d&cc=%s&l=russian".formatted(
				properties.getApiBaseUrl(), appId, countryCode);

		try {
			String responseBody = retryExecutor.get(url, appId);

			return parseResponse(appId, responseBody).map(data -> {
				data.setCountryCode(countryCode);
				return data;
			});
		} catch (RestClientException e) {
			throw new SteamApiException("Ошибка HTTP-запроса к Steam API для appId=" + appId, e);
		}
	}

	private Optional<SteamAppData> parseResponse(int appId, String responseBody) {
		if (responseBody == null || responseBody.isBlank()) {
			throw new SteamApiException("Пустой ответ Steam API для appId=" + appId);
		}
		try {
			JsonNode root = objectMapper.readTree(responseBody);
			JsonNode appNode = root == null ? null : root.get(String.valueOf(appId));

			if (appNode == null || !appNode.path("success").isBoolean()) {
				throw new SteamApiException("Отсутствует узел приложения или boolean success для appId=" + appId);
			}
			if (!appNode.get("success").booleanValue()) {
				log.warn("Steam API не вернул данные: appId={}", appId);
				return Optional.empty();
			}

			SteamAppData data = objectMapper.treeToValue(appNode.get("data"), SteamAppData.class);
			if (data == null || data.getSteamAppId() == null) {
				throw new SteamApiException("Отсутствует data или steam_appid для appId=" + appId);
			}
			return Optional.of(data);
		} catch (JsonProcessingException e) {
			throw new SteamApiException("Ошибка разбора ответа Steam API для appId=" + appId, e);
		}
	}
}
