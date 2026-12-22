package io.github.solar.parser.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

/**
 * DTO данных приложения из ответа Steam Store API (блок {@code data}).
 */
@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class SteamAppData {

	private String name;

	// Локальный контекст фактического запроса; ответ Steam не может его переопределить.
	@JsonIgnore
	private String countryCode;

	@JsonProperty("steam_appid")
	private Integer steamAppId;

	@JsonProperty("is_free")
	private Boolean free;

	@JsonProperty("price_overview")
	private SteamPriceOverview priceOverview;
}
