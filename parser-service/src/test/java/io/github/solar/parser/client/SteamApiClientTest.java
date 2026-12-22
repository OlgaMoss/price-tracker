package io.github.solar.parser.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.github.solar.parser.config.ParserBeanConfig;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.dto.SteamAppData;
import io.github.solar.parser.exception.SteamApiException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.web.client.RestClientResponseException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/**
 * Unit-тесты HTTP-клиента Steam Store API {@link SteamApiClient}.
 */
@DisplayName("SteamApiClient")
class SteamApiClientTest {

	@RegisterExtension
	static WireMockExtension wireMock = WireMockExtension.newInstance()
			.options(wireMockConfig().dynamicPort())
			.build();

	private SteamApiClient steamApiClient;
	private SteamParserProperties properties;
	private ObjectMapper objectMapper;
	private final AtomicLong retryTime = new AtomicLong();
	private final ArrayList<Duration> retryWaits = new ArrayList<>();

	/**
	 * Контракт базовых HTTP-повторов FEAT-01 с управляемым временем ожидания.
	 */
	@Nested
	@Timeout(10)
	class HttpRetryPolicyTest {

		/**
		 * Проверяет получение данных после единственного временного отказа сервера.
		 */
		@Test
		void shouldReturnAppDataAfterTwoAttempts_When503PrecedesSuccess() {
			// Given — первый запрос получает 503, второй получает данные приложения
			stubFailureThenSuccess(503, null);

			// When / Then — клиент возвращает корректные данные после двух HTTP-попыток
			assertThatCode(() -> assertThat(steamApiClient.fetchAppDetails(220).orElseThrow().getSteamAppId())
					.isEqualTo(220)).doesNotThrowAnyException();
			wireMock.verify(2, getRequestedFor(urlPathEqualTo("/api/appdetails")));
		}

		/**
		 * Проверяет минимальную серверную паузу от получения заголовков 429 до повторной отправки.
		 */
		@Test
		void shouldWaitForRetryAfterBeforeSecondAttempt_When429PrecedesSuccess() {
			// Given — две секунды превышают initial backoff 1,5s и проверяют приоритет Retry-After
			stubFailureThenSuccess(429, "2");
			var requestStarted = new ArrayList<Long>();
			var rateLimitReceived = new AtomicBoolean();
			var restClient = new ParserBeanConfig().steamRestClient(properties).mutate()
					.requestInterceptor((request, body, execution) -> {
				requestStarted.add(retryTime.get());
				var response = execution.execute(request, body);
				if (response.getStatusCode().value() == 429) {
					rateLimitReceived.set(true);
				}
				return response;
			}).build();
			var executor = new SteamHttpRetryExecutor(restClient, properties, duration -> {
				assertThat(rateLimitReceived.get()).isTrue();
				wireMock.verify(1, getRequestedFor(urlPathEqualTo("/api/appdetails")));
				retryWaits.add(duration);
				// Первое ожидание возвращается раньше срока: executor должен дождаться остатка.
				retryTime.addAndGet(retryWaits.size() == 1 ? duration.toNanos() / 2 : duration.toNanos());
			}, retryTime::get, () -> 0, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
			var client = new SteamApiClient(executor, objectMapper, properties);

			// When / Then — interceptor только наблюдает время, не реализуя retry или ожидание
			assertThatCode(() -> assertThat(client.fetchAppDetails(220).orElseThrow().getSteamAppId())
					.isEqualTo(220)).doesNotThrowAnyException();
			wireMock.verify(2, getRequestedFor(urlPathEqualTo("/api/appdetails")));
			assertThat(requestStarted).hasSize(2);
			assertThat(rateLimitReceived.get()).isTrue();
			assertThat(retryWaits).containsExactly(Duration.ofSeconds(2), Duration.ofSeconds(1));
			assertThat(Duration.ofNanos(requestStarted.get(1) - requestStarted.getFirst()))
					.as("Повтор не отправляется раньше срока Retry-After")
					.isGreaterThanOrEqualTo(Duration.ofSeconds(2));
		}

		/**
		 * Проверяет отсутствие повторов постоянной HTTP-ошибки.
		 */
		@Test
		void shouldThrowAfterOneAttempt_WhenHttpStatusIs404() {
			// Given — приложение недоступно по указанному URL
			wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
					.willReturn(aResponse().withStatus(404)));

			// When / Then — постоянная ошибка передаётся без повторных HTTP-запросов
			assertThatThrownBy(() -> steamApiClient.fetchAppDetails(220))
					.isInstanceOf(SteamApiException.class).hasMessageContaining("appId=220");
			wireMock.verify(1, getRequestedFor(urlPathEqualTo("/api/appdetails")));
		}

		/**
		 * Проверяет исчерпание трёх попыток при постоянной временной ошибке сервера.
		 */
		@Test
		void shouldThrowAfterThreeAttempts_WhenHttpStatusRemains503() {
			// Given — каждая попытка получает временную ошибку
			wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
					.willReturn(aResponse().withStatus(503)));

			// When / Then — после трёх попыток ошибка остаётся локальной ошибкой Steam API
			assertThatThrownBy(() -> steamApiClient.fetchAppDetails(220))
					.isInstanceOf(SteamApiException.class).hasMessageContaining("appId=220");
			wireMock.verify(3, getRequestedFor(urlPathEqualTo("/api/appdetails")));
		}

		/**
		 * Проверяет отсутствие лишних HTTP-запросов при успехе первой попытки.
		 */
		@Test
		void shouldReturnAppDataAfterOneAttempt_WhenFirstHttpResponseIs200() {
			// Given — первая попытка сразу возвращает корректные данные
			stubSuccessfulData("\"is_free\":true");

			// When — клиент получает данные приложения
			var data = steamApiClient.fetchAppDetails(220).orElseThrow();

			// Then — результат получен ровно одним HTTP-запросом
			assertThat(data.getSteamAppId()).isEqualTo(220);
			wireMock.verify(1, getRequestedFor(urlPathEqualTo("/api/appdetails")));
		}

		private void stubFailureThenSuccess(int status, String retryAfter) {
			var failure = aResponse().withStatus(status);
			if (retryAfter != null) {
				failure.withHeader("Retry-After", retryAfter);
			}
			wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
					.inScenario("retry-policy").whenScenarioStateIs(Scenario.STARTED)
					.willSetStateTo("available").willReturn(failure));
			wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
					.inScenario("retry-policy").whenScenarioStateIs("available")
					.willReturn(aResponse().withHeader("Content-Type", "application/json")
							.withBody("{\"220\":{\"success\":true,\"data\":{\"steam_appid\":220,\"is_free\":true}}}")));
		}
	}

	/** Проверяет фиксированную классификацию статусов и границу между HTTP и JSON. */
	@Nested
	class HttpRetryClassificationTest {

		/** Проверяет все временные HTTP-статусы и единственный разбор полученного JSON. */
		@ParameterizedTest
		@ValueSource(ints = {429, 500, 502, 503, 504})
		void shouldParseOnlySuccessfulResponse_WhenRetryableStatusPrecedesSuccess(int status) throws Exception {
			// Given — временный ответ содержит не JSON, а следующий ответ корректен
			wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
					.inScenario("classification").whenScenarioStateIs(Scenario.STARTED)
					.willSetStateTo("available").willReturn(aResponse().withStatus(status).withBody("not-json")));
			wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
					.inScenario("classification").whenScenarioStateIs("available")
					.willReturn(aResponse().withHeader("Content-Type", "application/json")
							.withBody("{\"220\":{\"success\":true,\"data\":{\"steam_appid\":220}}}")));

			// When — повторяется HTTP-запрос, а не разбор промежуточного тела
			var data = steamApiClient.fetchAppDetails(220).orElseThrow();

			// Then — два HTTP-запроса дают единственный разбор JSON
			assertThat(data.getSteamAppId()).isEqualTo(220);
			wireMock.verify(2, getRequestedFor(urlPathEqualTo("/api/appdetails")));
			verify(objectMapper).readTree(anyString());
			assertThat(retryWaits).containsExactly(Duration.ofMillis(1500));
		}

		/** Проверяет постоянные HTTP-ошибки без ожидания и попыток разбора их тела. */
		@ParameterizedTest
		@ValueSource(ints = {400, 401, 403, 404, 408, 501, 505})
		void shouldFailWithoutWaitingOrParsing_WhenStatusIsNotRetryable(int status) throws Exception {
			// Given — постоянная HTTP-ошибка с телом, непригодным для JSON parsing
			wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
					.willReturn(aResponse().withStatus(status).withBody("not-json")));

			// When / Then — исходная HTTP-причина сохраняется без повторов
			assertThatThrownBy(() -> steamApiClient.fetchAppDetails(220))
					.isInstanceOf(SteamApiException.class)
					.hasCauseInstanceOf(RestClientResponseException.class);
			wireMock.verify(1, getRequestedFor(urlPathEqualTo("/api/appdetails")));
			assertThat(retryWaits).isEmpty();
			verify(objectMapper, never()).readTree(anyString());
		}

		/** Проверяет сохранение последнего HTTP-отказа после трёх различных временных ответов. */
		@Test
		void shouldPreserveLastHttpCause_WhenAllThreeAttemptsFail() throws Exception {
			// Given — последовательно приходят разные HTTP-ошибки
			int[] statuses = {500, 502, 503};
			for (int attempt = 0; attempt < statuses.length; attempt++) {
				wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
						.inScenario("last-cause")
						.whenScenarioStateIs(attempt == 0 ? Scenario.STARTED : "attempt-" + attempt)
						.willSetStateTo("attempt-" + (attempt + 1))
						.willReturn(aResponse().withStatus(statuses[attempt]).withBody("failure-" + attempt)));
			}

			// When / Then — cause относится к третьему ответу, а JSON не разбирался
			assertThatThrownBy(() -> steamApiClient.fetchAppDetails(220))
					.isInstanceOf(SteamApiException.class).hasCauseInstanceOf(RestClientResponseException.class)
					.satisfies(error -> {
						var cause = (RestClientResponseException) error.getCause();
						assertThat(cause.getStatusCode().value()).isEqualTo(503);
						assertThat(cause.getResponseBodyAsString()).isEqualTo("failure-2");
					});
			wireMock.verify(3, getRequestedFor(urlPathEqualTo("/api/appdetails")));
			assertThat(retryWaits).containsExactly(Duration.ofMillis(1500), Duration.ofSeconds(3));
			verify(objectMapper, never()).readTree(anyString());
		}
	}

	/**
	 * Проверяет локальную классификацию ответов без JSON, включая отсутствие тела и пробелы.
	 */
	@ParameterizedTest(name = "HTTP {0}, body=[{1}]")
	@CsvSource({"204, ''", "200, ''", "200, '   '"})
	void shouldThrowSteamApiException_WhenResponseBodyIsEmptyOrWhitespace(int status, String body) {
		// Given — настоящий HTTP-ответ без данных приложения
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
				.willReturn(aResponse().withStatus(status).withHeader("Content-Type", "application/json").withBody(body)));

		// When / Then — пустой ответ должен быть локальной ошибкой с контекстом запрошенной игры
		assertThatThrownBy(() -> steamApiClient.fetchAppDetails(220))
				.isInstanceOf(SteamApiException.class).hasMessageContaining("appId=220");
	}

	/**
	 * Проверяет, что неполный успешный ответ не превращается в штатный пропуск.
	 */
	@ParameterizedTest
	@ValueSource(strings = {
			"{\"220\":{\"success\":true}}",
			"{\"220\":{\"success\":true,\"data\":null}}",
			"{\"220\":{\"success\":true,\"data\":{\"is_free\":true}}}"
	})
	void shouldRejectIncompleteSuccessfulResponse_WhenRequiredDataMissing(String body) {
		// Given — синтетический успешный ответ без data или steam_appid
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
				.willReturn(aResponse().withHeader("Content-Type", "application/json").withBody(body)));

		// When / Then — отсутствие обязательных данных является локальной ошибкой
		assertThatThrownBy(() -> steamApiClient.fetchAppDetails(220))
				.isInstanceOf(SteamApiException.class).hasMessageContaining("appId=220");
	}

	/**
	 * Проверяет сохранение отсутствующей цены на синтетических JSON-примерах BUG-01.
	 */
	@ParameterizedTest
	@ValueSource(strings = {"{}", "{\"currency\":\"USD\"}", "{\"final\":null}"})
	void shouldPreserveUnknownFinal_WhenFinalMissingOrNull(String overview) {
		// Given — синтетический ответ, не подтверждённая фикстура Steam
		stubSuccessfulData("\"is_free\":false,\"price_overview\":" + overview);

		// When — разбор ответа через HTTP-клиент
		SteamAppData data = steamApiClient.fetchAppDetails(220).orElseThrow();

		// Then — отсутствие значения не подменяется нулём
		assertThat((Object) data.getPriceOverview().getFinalPrice()).isNull();
	}

	/**
	 * Проверяет неизвестную бесплатность без навязывания платности или обязательной валидации.
	 */
	@ParameterizedTest
	@ValueSource(strings = {"", "\"is_free\":null,"})
	void shouldPreserveUnknownFree_WhenIsFreeMissingOrNull(String freeProperty) {
		// Given — синтетический ответ с полученной денежной ценой
		stubSuccessfulData(freeProperty + "\"price_overview\":{\"final\":499}");

		// When — разбор ответа через HTTP-клиент
		SteamAppData data = steamApiClient.fetchAppDetails(220).orElseThrow();

		// Then — Java-default false не становится исходным значением
		assertThat((Object) data.getFree()).isNull();
		assertThat(data.getPriceOverview().getFinalPrice()).isEqualTo(499);
	}

	/**
	 * Проверяет сохранение явно полученных false и нулевой денежной цены.
	 */
	@Test
	void shouldPreserveExplicitZeroAndFalse_WhenProvided() {
		// Given — синтетический ответ с явными значениями
		stubSuccessfulData("\"is_free\":false,\"price_overview\":{\"final\":0}");

		// When — разбор ответа через HTTP-клиент
		SteamAppData data = steamApiClient.fetchAppDetails(220).orElseThrow();

		// Then — ноль не означает бесплатность
		assertThat((Object) data.getFree()).isEqualTo(Boolean.FALSE);
		assertThat(data.getPriceOverview().getFinalPrice()).isZero();
	}

	/**
	 * Проверяет отсутствие и null блока цены на синтетических JSON-примерах.
	 */
	@ParameterizedTest
	@ValueSource(strings = {"\"is_free\":false", "\"is_free\":false,\"price_overview\":null"})
	void shouldPreserveMissingOverview_WhenOverviewMissingOrNull(String properties) {
		// Given — синтетический неполный ответ
		stubSuccessfulData(properties);

		// When — разбор ответа через HTTP-клиент
		SteamAppData data = steamApiClient.fetchAppDetails(220).orElseThrow();

		// Then — блок цены не синтезируется
		assertThat(data.getPriceOverview()).isNull();
	}

	/**
	 * Проверяет приоритет success=false над разбором цены и бесплатности.
	 */
	@Test
	void shouldSkipDataDeserialization_WhenSuccessIsFalse() {
		// Given — синтетический data, который нельзя десериализовать в SteamAppData
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
				.willReturn(aResponse().withHeader("Content-Type", "application/json")
						.withBody("{\"220\":{\"success\":false,\"data\":\"invalid-data\"}}")));

		// When — получение неуспешного ответа
		Optional<SteamAppData> result = steamApiClient.fetchAppDetails(220);

		// Then — поля data не извлекаются и не вызывают ошибку разбора
		assertThat(result).isEmpty();
	}

	/** Проверяет снимок фактической страны, если конфигурация меняется после HTTP-ответа. */
	@Test
	void shouldPreserveRequestCountry_WhenConfigurationChangesDuringParsing() throws Exception {
		// Given — ответ содержит полную цену, изменение настроек происходит только при разборе тела.
		properties.setCountryCode("ru");
		stubSuccessfulData("\"is_free\":false,\"price_overview\":{\"final\":499,\"currency\":\"USD\"}");
		org.mockito.Mockito.doAnswer(call -> {
			properties.setCountryCode("us");
			return call.callRealMethod();
		}).when(objectMapper).readTree(anyString());

		// When
		var data = steamApiClient.fetchAppDetails(220).orElseThrow();

		// Then — cc подтверждается WireMock, контекст не перечитывается из изменённой конфигурации.
		wireMock.verify(1, getRequestedFor(urlPathEqualTo("/api/appdetails"))
				.withQueryParam("cc", com.github.tomakehurst.wiremock.client.WireMock.equalTo("ru")));
		assertThat(properties.getCountryCode()).isEqualTo("us");
		assertThat(data.getCountryCode()).isEqualTo("ru");
	}

	private void stubSuccessfulData(String properties) {
		String body = "{\"220\":{\"success\":true,\"data\":{\"steam_appid\":220,"
				+ properties + "}}}";
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
				.willReturn(aResponse().withHeader("Content-Type", "application/json").withBody(body)));
	}

	@BeforeEach
	void setUp() {
		properties = new SteamParserProperties();
		properties.setApiBaseUrl("http://localhost:" + wireMock.getPort() + "/api/appdetails");
		properties.setCountryCode("us");

		retryTime.set(0);
		retryWaits.clear();
		objectMapper = spy(new ObjectMapper());
		var executor = new SteamHttpRetryExecutor(new ParserBeanConfig().steamRestClient(properties), properties, duration -> {
			retryWaits.add(duration);
			retryTime.addAndGet(duration.toNanos());
		}, retryTime::get, () -> 0, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
		steamApiClient = new SteamApiClient(executor, objectMapper, properties);
	}

	/**
	 * Проверяет успешный разбор ответа Steam API с ценой товара.
	 */
	@Test
	void shouldReturnAppData_WhenSteamApiRespondsSuccessfully() {
		// Given — подготовка данных и моков
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
				.willReturn(aResponse()
						.withStatus(200)
						.withHeader("Content-Type", "application/json")
						.withBody("""
								{
								  "220": {
								    "success": true,
								    "data": {
								      "name": "Half-Life 2",
								      "steam_appid": 220,
								      "is_free": false,
								      "price_overview": {
								        "currency": "USD",
								        "initial": 999,
								        "final": 499,
								        "discount_percent": 50
								      }
								    }
								  }
								}
								""")));

		// When — выполнение тестируемого действия
		Optional<SteamAppData> result = steamApiClient.fetchAppDetails(220);

		// Then — проверка результатов
		assertThat(result).isPresent();
		assertThat(result.get().getName()).isEqualTo("Half-Life 2");
		assertThat(result.get().getSteamAppId()).isEqualTo(220);
		assertThat(result.get().getPriceOverview().getFinalPrice()).isEqualTo(499);
	}

	/**
	 * Проверяет возврат пустого результата при success=false от Steam API.
	 */
	@Test
	void shouldReturnEmpty_WhenSteamApiReturnsUnsuccessfulResponse() {
		// Given — подготовка данных и моков
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
				.willReturn(aResponse()
						.withStatus(200)
						.withHeader("Content-Type", "application/json")
						.withBody("""
								{
								  "999": {
								    "success": false
								  }
								}
								""")));

		// When — выполнение тестируемого действия
		Optional<SteamAppData> result = steamApiClient.fetchAppDetails(999);

		// Then — проверка результатов
		assertThat(result).isEmpty();
	}

	/**
	 * Проверяет выброс исключения при некорректном JSON-ответе.
	 */
	@Test
	void shouldThrowSteamApiException_WhenResponseIsInvalidJson() {
		// Given — подготовка данных и моков
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
				.willReturn(aResponse()
						.withStatus(200)
						.withHeader("Content-Type", "application/json")
						.withBody("not-json")));

		// When / Then — выполнение и проверка исключения
		assertThatThrownBy(() -> steamApiClient.fetchAppDetails(220))
				.isInstanceOf(SteamApiException.class)
				.hasMessageContaining("appId=220");
	}
}
