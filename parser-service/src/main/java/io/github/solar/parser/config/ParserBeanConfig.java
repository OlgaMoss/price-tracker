package io.github.solar.parser.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.solar.parser.client.SteamHttpRetryExecutor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestClient;
import org.springframework.http.client.JdkClientHttpRequestFactory;

import java.net.http.HttpClient;
import java.time.Clock;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Конфигурация инфраструктурных бинов парсера.
 */
@Configuration
public class ParserBeanConfig {

	/**
	 * Создаёт Steam HTTP-клиент с явными ограничениями подключения и чтения ответа.
	 *
	 * @param properties настройки transport и retry
	 * @return настроенный RestClient
	 */
	@Bean
	public RestClient steamRestClient(SteamParserProperties properties) {
		SteamHttpRetryExecutor.validate(properties);
		var httpClient = HttpClient.newBuilder().connectTimeout(properties.getHttp().getConnectTimeout()).build();
		var factory = new JdkClientHttpRequestFactory(httpClient);
		factory.setReadTimeout(properties.getHttp().getReadTimeout());
		return RestClient.builder()
				.requestFactory(factory)
				.defaultHeader("User-Agent", "SteamPriceMonitor/1.0")
				.build();
	}

	/**
	 * Создаёт исполнитель HTTP-повторов с реальными монотонным временем и прерываемым ожиданием.
	 *
	 * @param restClient HTTP-клиент Steam
	 * @param properties настройки парсера
	 * @return исполнитель ограниченных HTTP-повторов
	 */
	@Bean
	public SteamHttpRetryExecutor steamHttpRetryExecutor(RestClient restClient, SteamParserProperties properties) {
		return new SteamHttpRetryExecutor(restClient, properties,
				duration -> TimeUnit.NANOSECONDS.sleep(duration.toNanos()), System::nanoTime,
				() -> ThreadLocalRandom.current().nextDouble(), Clock.systemUTC());
	}

	@Bean
	public ObjectMapper objectMapper() {
		return new ObjectMapper();
	}
}
