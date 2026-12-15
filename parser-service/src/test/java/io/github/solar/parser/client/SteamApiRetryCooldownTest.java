package io.github.solar.parser.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.config.ParserBeanConfig;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.exception.SteamApiException;
import io.github.solar.parser.kafka.RawPriceProducer;
import io.github.solar.parser.service.ParsingResult;
import io.github.solar.parser.service.SteamPriceParsingService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * RED B: HTTP Retry-After, общий cooldown одного клиента и результат обхода при ограничении Steam.
 * Настоящий HTTP проходит через WireMock; время, ожидание и jitter полностью управляются тестом.
 */
class SteamApiRetryCooldownTest {

	private static final Instant NOW = Instant.parse("2026-12-15T08:00:00Z");
	private static final String PATH = "/api/appdetails";

	@RegisterExtension
	static WireMockExtension wireMock = WireMockExtension.newInstance()
			.options(wireMockConfig().dynamicPort()).build();

	private SteamParserProperties properties;
	private VirtualTime time;
	private SteamApiClient client;
	private RawPriceProducer producer;
	private final List<RequestTime> requests = new ArrayList<>();
	private double jitter;

	@BeforeEach
	void setUp() {
		properties = new SteamParserProperties();
		properties.setApiBaseUrl(wireMock.baseUrl() + PATH);
		properties.setRequestDelayMs(0);
		properties.setAppIds(List.of(220, 570, 730));
		time = new VirtualTime();
		requests.clear();
		jitter = 0.999;
		var restClient = new ParserBeanConfig().steamRestClient(properties).mutate()
				.requestInterceptor((request, body, execution) -> {
					int appId = Integer.parseInt(request.getURI().getQuery().split("&")[0].substring("appids=".length()));
					requests.add(new RequestTime(appId, time.nanos.get()));
					return execution.execute(request, body);
				}).build();
		var executor = new SteamHttpRetryExecutor(restClient, properties, time::await, time.nanos::get,
				() -> jitter, Clock.fixed(NOW, ZoneOffset.UTC));
		client = spy(new SteamApiClient(executor, new ObjectMapper(), properties));
		producer = mock(RawPriceProducer.class);
	}

	/** Проверяет оба формата Retry-After, fallback и минимальную локальную паузу. */
	@ParameterizedTest(name = "HTTP {0}, Retry-After={1}, pause={2}")
	@MethodSource("retryAfterCases")
	void shouldRespectServerDelayOrFallback_WhenTemporaryResponsePrecedesSuccess(
			int status, String retryAfter, Duration expected) {
		// Given — фиксированный Clock и детерминированный jitter исключают зависимость от реального времени
		stubFailureThenSuccess(status, retryAfter);

		// When — клиент получает временную ошибку, затем успешный ответ
		var result = client.fetchAppDetails(220).orElseThrow();

		// Then — повтор возможен только после рассчитанной паузы
		assertThat(result.getSteamAppId()).isEqualTo(220);
		assertThat(time.waits).containsExactly(expected);
		assertThat(requests).containsExactly(new RequestTime(220, 0), new RequestTime(220, expected.toNanos()));
		verifyRequests(220, 2);
	}

	private static Stream<Arguments> retryAfterCases() {
		return Stream.of(
				Arguments.of(429, "5", Duration.ofSeconds(5)),
				Arguments.of(429, httpDate(5), Duration.ofSeconds(5)),
				Arguments.of(429, null, Duration.ofMillis(1500)),
				Arguments.of(429, "invalid", Duration.ofMillis(1500)),
				Arguments.of(429, "0", Duration.ofMillis(1500)),
				Arguments.of(429, httpDate(-60), Duration.ofMillis(1500)),
				Arguments.of(429, "8", Duration.ofSeconds(8)),
				Arguments.of(503, "5", Duration.ofSeconds(5)),
				Arguments.of(503, httpDate(5), Duration.ofSeconds(5)),
				Arguments.of(503, null, Duration.ofMillis(1500)),
				Arguments.of(503, "invalid", Duration.ofMillis(1500))
		);
	}

	/** Проверяет приоритет серверной паузы над уменьшенным jitter вторым exponential backoff. */
	@ParameterizedTest
	@ValueSource(ints = {429, 503})
	void shouldNotShortenRetryAfterByJitter_WhenSecondRetryHasLargerBackoff(int status) {
		// Given — на втором повторе base=3s, jitter уменьшает его ниже серверных 2s
		stubAttempt(0, 500, null);
		stubAttempt(1, status, "2");
		stubAttemptSuccess(2);

		// When — третья попытка завершает запрос
		client.fetchAppDetails(220).orElseThrow();

		// Then — серверная пауза не сокращается до jittered backoff
		assertThat(time.waits).containsExactly(Duration.ofMillis(1500), Duration.ofSeconds(2));
		assertThat(requests.get(2).atNanos() - requests.get(1).atNanos()).isEqualTo(Duration.ofSeconds(2).toNanos());
		verifyRequests(220, 3);
	}

	/** Проверяет, что огромный Retry-After не переполняется и не превращается в короткий fallback. */
	@ParameterizedTest
	@ValueSource(strings = {"9223372036854775807", "999999999999999999999999999999999999999999"})
	void shouldAvoidOverflowAndPrematureRetry_WhenRetryAfterExceedsNumericRange(String retryAfter) {
		// Given — пауза заведомо превышает 30s budget
		stubFailureThenSuccess(429, retryAfter);

		// When / Then — клиент не ждёт бессмысленно и не отправляет следующий HTTP-запрос
		assertThatThrownBy(() -> client.fetchAppDetails(220)).isInstanceOf(SteamApiException.class);
		assertThat(time.waits).isEmpty();
		assertThat(time.nanos.get()).isZero();
		verifyRequests(220, 1);
	}

	/** Проверяет защиту сохранённого deadline от переполнения при огромном Retry-After. */
	@ParameterizedTest
	@ValueSource(ints = {429, 503})
	void shouldKeepHugeCooldownWithoutDeadlineOverflow_WhenMonotonicOriginIsNonZero(int status) {
		// Given — сложение ненулевого nanoTime с огромной паузой не должно разрешать запрос раньше срока
		time.nanos.set(Duration.ofSeconds(17).toNanos());
		stubFailure(220, status, "999999999999999999999999999999999999999999");
		stubSuccess(570);
		assertThatThrownBy(() -> client.fetchAppDetails(220)).isInstanceOf(SteamApiException.class);

		// When / Then — следующий вызов тоже заблокирован, а не отправлен из-за переполнения deadline
		assertThatThrownBy(() -> client.fetchAppDetails(570)).isInstanceOf(SteamApiException.class);
		verifyRequests(220, 1);
		verifyRequests(570, 0);
		assertThat(time.waits).isEmpty();
	}

	/** Проверяет сохранение cooldown последней попытки, включая fallback без заголовка. */
	@ParameterizedTest(name = "HTTP {0}, Retry-After={1}")
	@MethodSource("finalAttemptCooldownCases")
	void shouldDelayNextGame_WhenFinalAttemptEstablishesCooldown(int status, String header, Duration expected) {
		// Given — единственная разрешённая попытка ошибочна; следующий appId корректен
		properties.getRetry().setMaxAttempts(1);
		stubFailure(220, status, header);
		stubSuccess(570);
		assertThatThrownBy(() -> client.fetchAppDetails(220)).isInstanceOf(SteamApiException.class);

		// When — независимый вызов использует тот же singleton executor
		client.fetchAppDetails(570).orElseThrow();

		// Then — cooldown не теряется при исчерпании attempts предыдущего вызова
		assertThat(time.waits).containsExactly(expected);
		assertThat(requests).containsExactly(new RequestTime(220, 0), new RequestTime(570, expected.toNanos()));
		verifyRequests(220, 1);
		verifyRequests(570, 1);
	}

	private static Stream<Arguments> finalAttemptCooldownCases() {
		return Stream.of(
				Arguments.of(429, "10", Duration.ofSeconds(10)),
				Arguments.of(503, "10", Duration.ofSeconds(10)),
				Arguments.of(429, null, Duration.ofMillis(1500)),
				Arguments.of(503, null, Duration.ofMillis(1500))
		);
	}

	/** Проверяет сохранение ограничения именно третьей, а не только первой попытки. */
	@ParameterizedTest
	@ValueSource(ints = {429, 503})
	void shouldRetainLastCooldown_WhenThirdAttemptExhaustsRetries(int status) {
		// Given — первые паузы короткие, а последний ответ задаёт новое ограничение на 10s
		jitter = 0;
		stubAttempt(0, status, "2");
		stubAttempt(1, status, "2");
		stubAttempt(2, status, "10");
		stubSuccess(570);
		assertThatThrownBy(() -> client.fetchAppDetails(220)).isInstanceOf(SteamApiException.class);
		long lastResponseTime = time.nanos.get();

		// When — начинается следующая игра
		client.fetchAppDetails(570).orElseThrow();

		// Then — ограничение последнего ответа переживает завершение вызова
		assertThat(time.waits.getLast()).isEqualTo(Duration.ofSeconds(10));
		assertThat(requests.getLast()).isEqualTo(new RequestTime(570, lastResponseTime + Duration.ofSeconds(10).toNanos()));
		verifyRequests(220, 3);
		verifyRequests(570, 1);
	}

	/** Проверяет соблюдение длинного ограничения до применения более короткого следующего ответа. */
	@ParameterizedTest
	@ValueSource(ints = {429, 503})
	void shouldKeepEarlierCooldownBeforeApplyingShorterRestriction_WhenGamesAreSequential(int status) {
		// Given — после ограничения 10s прошло только 2s, следующая игра вернёт ограничение 2s
		properties.getRetry().setMaxAttempts(1);
		stubFailure(220, status, "10");
		stubFailure(570, status, "2");
		stubSuccess(730);
		assertThatThrownBy(() -> client.fetchAppDetails(220)).isInstanceOf(SteamApiException.class);
		time.nanos.addAndGet(Duration.ofSeconds(2).toNanos());

		// When — ещё две игры обращаются к тому же executor
		assertThatThrownBy(() -> client.fetchAppDetails(570)).isInstanceOf(SteamApiException.class);
		client.fetchAppDetails(730).orElseThrow();

		// Then — новая короткая пауза не позволяет обойти ранее установленный notBefore
		assertThat(time.waits).containsExactly(Duration.ofSeconds(8), Duration.ofSeconds(2));
		assertThat(requests).containsExactly(new RequestTime(220, 0),
				new RequestTime(570, Duration.ofSeconds(10).toNanos()),
				new RequestTime(730, Duration.ofSeconds(12).toNanos()));
	}

	/** Проверяет отсутствие общего cooldown у остальных временных HTTP-статусов. */
	@ParameterizedTest
	@ValueSource(ints = {500, 502, 504})
	void shouldNotDelayIndependentGame_WhenFailureDoesNotEstablishServerCooldown(int status) {
		// Given — обычная временная ошибка исчерпала единственную разрешённую попытку
		properties.getRetry().setMaxAttempts(1);
		stubFailure(220, status, null);
		stubSuccess(570);
		assertThatThrownBy(() -> client.fetchAppDetails(220)).isInstanceOf(SteamApiException.class);

		// When — начинается независимая игра
		client.fetchAppDetails(570).orElseThrow();

		// Then — ограничения предыдущей игры не перенесены
		assertThat(time.waits).isEmpty();
		assertThat(requests).containsExactly(new RequestTime(220, 0), new RequestTime(570, 0));
	}

	/** Сценарий A: сохраняет первую публикацию, отмечает текущую failed и останавливает обход. */
	@ParameterizedTest
	@ValueSource(ints = {429, 503})
	void shouldStopWithRateLimitedAfterCurrentFailure_WhenServerDelayExceedsBudget(int status) {
		// Given — вторая игра требует паузу 60s при budget 30s
		stubSuccess(220);
		stubFailure(570, status, "60");
		stubSuccess(730);

		// When — настоящий оркестратор получает ответ от настоящего HTTP-клиента
		var result = service().parseAndPublishAll();

		// Then — подтверждённая публикация сохранена, третья позиция не начата
		assertResult(result, 1, 0, 1, 1, "RATE_LIMITED");
		verifyRequests(220, 1);
		verifyRequests(570, 1);
		verifyRequests(730, 0);
		verify(producer).publish(any(ProductPriceMessage.class));
		assertThat(time.waits).isEmpty();
	}

	/** Сценарий B: новый обход заблокирован cooldown завершённого предыдущего вызова до первого HTTP. */
	@ParameterizedTest
	@ValueSource(ints = {429, 503})
	void shouldLeaveBlockedPositionsNotProcessed_WhenSavedCooldownPreventsFirstAttempt(int status) {
		// Given — предыдущий вызов завершился; общий executor должен сохранить его ограничение
		stubFailure(220, status, "60");
		assertThatThrownBy(() -> client.fetchAppDetails(220)).isInstanceOf(SteamApiException.class);
		properties.setAppIds(List.of(570, 730));
		stubSuccess(570);
		stubSuccess(730);

		// When — следующий обход не располагает достаточным budget для соблюдения cooldown
		var result = service().parseAndPublishAll();

		// Then — ни одна позиция нового обхода не становится failed и HTTP не начинается
		assertResult(result, 0, 0, 0, 2, "RATE_LIMITED");
		verifyRequests(570, 0);
		verifyRequests(730, 0);
		verify(producer, org.mockito.Mockito.never()).publish(any());
	}

	/** Сценарий C: обычное исчерпание attempts для 503 не означает блокирующий RATE_LIMITED. */
	@Test
	void shouldContinueAfterLocalFailure_When503ExhaustsAttemptsWithoutBlockingCooldown() {
		// Given — fallback 1,5s не блокирует новый budget следующей игры
		stubSuccess(220);
		stubFailure(570, 503, null);
		stubSuccess(730);

		// When — клиент исчерпывает три попытки второй игры
		var result = service().parseAndPublishAll();

		// Then — ошибка локальна, обход завершён, каждая корректная позиция опубликована один раз
		assertResult(result, 2, 0, 1, 0, "COMPLETED");
		verifyRequests(570, 3);
		verifyRequests(730, 1);
		verify(producer, times(2)).publish(any());
	}

	/** Проверяет, что обычное исчерпание budget без cooldown не маскируется как RATE_LIMITED. */
	@ParameterizedTest
	@ValueSource(ints = {500, 502, 504})
	void shouldContinueAfterLocalFailure_WhenOnlyRetryBudgetIsExhausted(int status) {
		// Given — после первой ошибки пауза с резервом 5s не помещается в budget 6s
		properties.getRetry().setMaxElapsedTime(Duration.ofSeconds(6));
		stubSuccess(220);
		stubFailure(570, status, null);
		stubSuccess(730);

		// When — обычный budget останавливает повторы текущей игры
		var result = service().parseAndPublishAll();

		// Then — следующая игра обрабатывается, сохраняется инвариант счётчиков
		assertResult(result, 2, 0, 1, 0, "COMPLETED");
		verifyRequests(570, 1);
		verifyRequests(730, 1);
	}

	/** Проверяет interruption при ожидании сохранённого cooldown и приоритет INTERRUPTED над RATE_LIMITED. */
	@ParameterizedTest
	@ValueSource(ints = {429, 503})
	void shouldStopWithInterruptedAndPreserveCause_WhenCooldownWaitIsInterrupted(int status) {
		// Given — предыдущая игра завершена с cooldown 10s, следующее ожидание будет прервано
		properties.getRetry().setMaxAttempts(1);
		stubFailure(220, status, "10");
		assertThatThrownBy(() -> client.fetchAppDetails(220)).isInstanceOf(SteamApiException.class);
		properties.setAppIds(List.of(570, 730));
		stubSuccess(570);
		stubSuccess(730);
		var interruption = new InterruptedException("cooldown interrupted");
		time.waitAction = duration -> { throw interruption; };
		var captured = new AtomicReference<SteamApiException>();
		doAnswer(invocation -> {
			try {
				return invocation.callRealMethod();
			} catch (SteamApiException e) {
				captured.set(e);
				throw e;
			}
		}).when(client).fetchAppDetails(570);

		try {
			// When — оркестратор начинает обработку позиции и входит в ожидание cooldown
			var result = service().parseAndPublishAll();

			// Then — нет HTTP, flag и исходная причина доступны, обход остановлен как INTERRUPTED
			assertSoftly(softly -> {
				softly.assertThat(result.getStopReason().name()).isEqualTo("INTERRUPTED");
				softly.assertThat(result.getPublished()).isZero();
				softly.assertThat(result.getSkipped()).isZero();
				softly.assertThat(result.getFailed()).isEqualTo(1);
				softly.assertThat(result.getNotProcessed()).isEqualTo(1);
				softly.assertThat(result.getPublished() + result.getSkipped() + result.getFailed() + result.getNotProcessed())
						.isEqualTo(properties.getAppIds().size());
				softly.assertThat(Thread.currentThread().isInterrupted()).isTrue();
				softly.assertThat(captured.get()).isNotNull();
				if (captured.get() != null) {
					softly.assertThat(captured.get()).hasCause(interruption);
				}
			});
			verifyRequests(570, 0);
			verifyRequests(730, 0);
			verify(producer, org.mockito.Mockito.never()).publish(any());
		} finally {
			// Interrupt flag тестового потока не должен влиять на следующие тесты.
			Thread.interrupted();
		}
	}

	private SteamPriceParsingService service() {
		return new SteamPriceParsingService(client, producer, properties);
	}

	private void assertResult(ParsingResult result, int published, int skipped, int failed, int notProcessed, String reason) {
		assertSoftly(softly -> {
			softly.assertThat(result.getPublished()).as("published").isEqualTo(published);
			softly.assertThat(result.getSkipped()).as("skipped").isEqualTo(skipped);
			softly.assertThat(result.getFailed()).as("failed").isEqualTo(failed);
			softly.assertThat(result.getNotProcessed()).as("notProcessed").isEqualTo(notProcessed);
			// Проверяем будущий enum по имени без временных production-заглушек или compilation RED.
			softly.assertThat(result.getStopReason().name()).as("stopReason").isEqualTo(reason);
			softly.assertThat(result.getPublished() + result.getSkipped() + result.getFailed() + result.getNotProcessed())
					.as("Каждая позиция учитывается ровно один раз").isEqualTo(properties.getAppIds().size());
		});
	}

	private static String httpDate(long offsetSeconds) {
		return DateTimeFormatter.RFC_1123_DATE_TIME.format(NOW.plusSeconds(offsetSeconds).atZone(ZoneOffset.UTC));
	}

	private void verifyRequests(int appId, int expected) {
		wireMock.verify(expected, getRequestedFor(urlPathEqualTo(PATH)).withQueryParam("appids", equalTo("" + appId)));
	}

	private ResponseDefinitionBuilder failure(int status, String retryAfter) {
		var response = aResponse().withStatus(status).withBody("temporary failure");
		return retryAfter == null ? response : response.withHeader("Retry-After", retryAfter);
	}

	private void stubFailure(int appId, int status, String retryAfter) {
		wireMock.stubFor(get(urlPathEqualTo(PATH)).withQueryParam("appids", equalTo("" + appId))
				.willReturn(failure(status, retryAfter)));
	}

	private void stubSuccess(int appId) {
		wireMock.stubFor(get(urlPathEqualTo(PATH)).withQueryParam("appids", equalTo("" + appId))
				.willReturn(success(appId)));
	}

	private ResponseDefinitionBuilder success(int appId) {
		return aResponse().withHeader("Content-Type", "application/json")
				.withBody("{\"" + appId + "\":{\"success\":true,\"data\":{\"steam_appid\":" + appId + ",\"is_free\":true}}}");
	}

	private void stubFailureThenSuccess(int status, String retryAfter) {
		stubAttempt(0, status, retryAfter);
		stubAttemptSuccess(1);
	}

	private void stubAttempt(int attempt, int status, String retryAfter) {
		wireMock.stubFor(get(urlPathEqualTo(PATH)).withQueryParam("appids", equalTo("220"))
				.inScenario("retry-after").whenScenarioStateIs(attempt == 0 ? Scenario.STARTED : "attempt-" + attempt)
				.willSetStateTo("attempt-" + (attempt + 1)).willReturn(failure(status, retryAfter)));
	}

	private void stubAttemptSuccess(int attempt) {
		wireMock.stubFor(get(urlPathEqualTo(PATH)).withQueryParam("appids", equalTo("220"))
				.inScenario("retry-after").whenScenarioStateIs("attempt-" + attempt).willReturn(success(220)));
	}

	/** Виртуальное монотонное время и подменяемая стратегия ожидания для RED B. */
	private static class VirtualTime {
		private final AtomicLong nanos = new AtomicLong();
		private final List<Duration> waits = new ArrayList<>();
		private SteamHttpRetryExecutor.WaitStrategy waitAction = duration -> nanos.addAndGet(duration.toNanos());

		private void await(Duration duration) throws InterruptedException {
			waits.add(duration);
			waitAction.await(duration);
		}
	}

	/** Момент фактической HTTP-отправки, наблюдаемый interceptor до обращения к transport. */
	private record RequestTime(int appId, long atNanos) { }
}
