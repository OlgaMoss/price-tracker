package io.github.solar.parser.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Конфигурация парсера Steam: список приложений, регион, расписание и параметры Kafka.
 */
@Data
@ConfigurationProperties(prefix = "steam.parser")
public class SteamParserProperties {

	private List<Integer> appIds = new ArrayList<>();
	private String countryCode = "ru";
	private String scheduleCron = "0 */15 * * * *";
	private String kafkaTopic = "raw-prices";
	private long requestDelayMs = 1_500L;
	private boolean runOnce = false;
	private String apiBaseUrl = "https://store.steampowered.com/api/appdetails";
	private Http http = new Http();
	private Retry retry = new Retry();

	/** Параметры JDK HTTP transport для одного запроса. */
	@Data
	public static class Http {
		private Duration connectTimeout = Duration.ofSeconds(2);
		private Duration readTimeout = Duration.ofSeconds(5);
	}

	/** Ограничения и задержки повторных HTTP-попыток. */
	@Data
	public static class Retry {
		private int maxAttempts = 3;
		private Duration maxElapsedTime = Duration.ofSeconds(30);
		private Duration initialBackoff = Duration.ofMillis(1500);
		private double multiplier = 2;
		private Duration maxBackoff = Duration.ofSeconds(6);
		private double jitterFactor = 0.5;
	}
}
