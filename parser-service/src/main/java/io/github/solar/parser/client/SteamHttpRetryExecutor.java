package io.github.solar.parser.client;

import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.exception.SteamApiException;
import io.github.solar.parser.exception.SteamRateLimitedException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.util.Assert;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.client.RestClientException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;

/**
 * Выполняет ограниченные повторы HTTP GET Steam без разбора JSON, маппинга и публикации Kafka.
 * HTTP-операции сериализованы; cooldown ответов 429/503 сохраняется между вызовами одного executor.
 */
@Slf4j
@RequiredArgsConstructor
public class SteamHttpRetryExecutor {

	private final RestClient restClient;
	private final SteamParserProperties properties;
	private final WaitStrategy waitStrategy;
	private final LongSupplier nanoTime;
	private final DoubleSupplier random;
	private final Clock clock;
	private final ReentrantLock httpLock = new ReentrantLock();

	// Пара «начало, длительность» исключает переполнение nanoTime + большой Retry-After.
	// Все обращения к cooldown выполняются под httpLock.
	private long cooldownStarted;
	private long cooldownNanos;
	private RestClientResponseException cooldownCause;

	/**
	 * Получает HTTP-тело с повторами только для фиксированного набора временных HTTP-статусов.
	 *
	 * @param url адрес запроса
	 * @param appId запрошенное приложение для диагностики
	 * @return тело успешного ответа, возможно null при отсутствии тела
	 */
	public String get(String url, int appId) {
		validate(properties);
		long started = nanoTime.getAsLong();
		long budget = properties.getRetry().getMaxElapsedTime().toNanos();
		boolean locked = false;
		try {
			checkInterrupted(appId);
			locked = httpLock.tryLock(Math.max(0, remaining(started, budget)), TimeUnit.NANOSECONDS);
			if (!locked) {
				throw new SteamApiException("Исчерпан HTTP retry budget при ожидании lock для appId=" + appId);
			}
			return getUnderLock(url, appId, started, budget);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new SteamApiException("Прервано ожидание HTTP lock для appId=" + appId, e);
		} finally {
			if (locked) {
				httpLock.unlock();
			}
		}
	}

	private String getUnderLock(String url, int appId, long started, long budget) {
		var policy = properties.getRetry();
		long requestReserve = properties.getHttp().getReadTimeout().toNanos();
		long backoff = policy.getInitialBackoff().toNanos();
		RestClientException lastFailure = null;
		boolean requestAttempted = false;
		for (int attempt = 1; attempt <= policy.getMaxAttempts(); attempt++) {
			awaitCooldown(started, budget, requestReserve, appId, requestAttempted, lastFailure);
			checkInterrupted(appId);
			if (remaining(started, budget) < requestReserve) {
				throw new SteamApiException("Исчерпан HTTP retry budget для appId=" + appId, lastFailure);
			}
			try {
				requestAttempted = true;
				return restClient.get().uri(url).retrieve().body(String.class);
			} catch (RestClientException e) {
				lastFailure = e;
				checkInterrupted(appId);
				int status = e instanceof RestClientResponseException response ? response.getStatusCode().value() : 0;
				if (!(status == 0 ? isTransientTransportFailure(e) : isRetryable(status))) {
					throw e;
				}
				long delay = Math.max(policy.getInitialBackoff().toNanos(),
						(long) (backoff * (1 - policy.getJitterFactor() * random.getAsDouble())));
				boolean serverCooldown = status == 429 || status == 503;
				if (serverCooldown) {
					var response = (RestClientResponseException) e;
					updateCooldown(Math.max(delay, retryAfter(response.getResponseHeaders())), response);
					checkCooldownFits(started, budget, requestReserve, appId, true, e);
				}
				// Последняя попытка также сохраняет cooldown, но не ждёт его без необходимости.
				if (attempt == policy.getMaxAttempts()) {
					throw e;
				}
				log.debug("Повтор Steam HTTP: appId={}, attempt={}, status={}, delayNs={}",
						appId, attempt + 1, status, serverCooldown ? cooldownRemaining() : delay);
				if (!serverCooldown) {
					await(delay, started, budget, requestReserve, appId, e);
				}
				backoff = (long) Math.min(policy.getMaxBackoff().toNanos(), backoff * policy.getMultiplier());
			}
		}
		throw new IllegalStateException("Недостижимое завершение HTTP retry");
	}

	private void updateCooldown(long delay, RestClientResponseException cause) {
		long now = nanoTime.getAsLong();
		if (delay > cooldownRemaining(now)) {
			cooldownStarted = now;
			cooldownNanos = delay;
			cooldownCause = cause;
		}
	}

	private long cooldownRemaining() {
		return cooldownRemaining(nanoTime.getAsLong());
	}

	private long cooldownRemaining(long now) {
		if (cooldownNanos == 0) {
			return 0;
		}
		long elapsed = now - cooldownStarted;
		if (elapsed < 0) {
			// Консервативно сохраняем паузу, если интервал вышел за диапазон signed long.
			return cooldownNanos;
		}
		if (elapsed >= cooldownNanos) {
			cooldownNanos = 0;
			cooldownCause = null;
			return 0;
		}
		return cooldownNanos - elapsed;
	}

	private void checkCooldownFits(long started, long budget, long reserve, int appId,
			boolean requestAttempted, RestClientException lastFailure) {
		checkInterrupted(appId);
		long left = cooldownRemaining();
		if (left > 0 && left > remaining(started, budget) - reserve) {
			throw new SteamRateLimitedException(appId, requestAttempted,
					lastFailure == null ? cooldownCause : lastFailure);
		}
	}

	private void awaitCooldown(long started, long budget, long reserve, int appId,
			boolean requestAttempted, RestClientException lastFailure) {
		checkInterrupted(appId);
		long left = cooldownRemaining();
		while (left > 0) {
			checkCooldownFits(started, budget, reserve, appId, requestAttempted, lastFailure);
			waitFor(Duration.ofNanos(left), appId);
			checkInterrupted(appId);
			left = cooldownRemaining();
		}
	}

	/**
	 * Проверяет конфигурацию до создания HTTP transport и выполнения запросов.
	 *
	 * @param properties настройки парсера
	 */
	public static void validate(SteamParserProperties properties) {
		var http = properties.getHttp();
		var retry = properties.getRetry();
		positiveMillis(http.getConnectTimeout());
		positiveMillis(http.getReadTimeout());
		positiveMillis(retry.getMaxElapsedTime());
		positiveMillis(retry.getInitialBackoff());
		positiveMillis(retry.getMaxBackoff());
		Assert.isTrue(http.getConnectTimeout().compareTo(http.getReadTimeout()) <= 0, "connect-timeout > read-timeout");
		Assert.isTrue(http.getReadTimeout().compareTo(retry.getMaxElapsedTime()) <= 0, "read-timeout > retry budget");
		Assert.isTrue(retry.getMaxAttempts() >= 1, "max-attempts must be >= 1");
		Assert.isTrue(Double.isFinite(retry.getMultiplier()) && retry.getMultiplier() >= 1, "Invalid multiplier");
		Assert.isTrue(Double.isFinite(retry.getJitterFactor()) && retry.getJitterFactor() >= 0
				&& retry.getJitterFactor() <= 1, "Invalid jitter-factor");
		Assert.isTrue(retry.getMaxBackoff().compareTo(retry.getInitialBackoff()) >= 0, "max-backoff < initial-backoff");
	}

	private static void positiveMillis(Duration duration) {
		Assert.notNull(duration, "Duration is required");
		Assert.isTrue(duration.toMillis() > 0 && duration.getNano() % 1_000_000 == 0,
				"Duration must be positive with millisecond precision");
		duration.toNanos(); // Отклоняем значения, которые нельзя безопасно измерять монотонным временем.
	}

	private boolean isTransientTransportFailure(Throwable error) {
		boolean transientCause = false;
		for (Throwable cause = error; cause != null; cause = cause.getCause()) {
			if (cause instanceof javax.net.ssl.SSLException || cause instanceof java.security.cert.CertificateException
					|| cause instanceof java.net.URISyntaxException || cause instanceof IllegalArgumentException
					|| cause instanceof InterruptedException) {
				return false;
			}
			if (cause instanceof java.net.ConnectException || cause instanceof java.net.UnknownHostException
					|| cause instanceof java.net.http.HttpTimeoutException || cause instanceof java.net.SocketTimeoutException
					|| cause instanceof java.io.EOFException) {
				transientCause = true;
			}
			// SocketException включает постоянные ошибки: принимаем только подтверждённый reset.
			if (cause instanceof java.net.SocketException && "Connection reset".equals(cause.getMessage())) {
				transientCause = true;
			}
		}
		return transientCause;
	}

	private boolean isRetryable(int status) {
		return status == 429 || status == 500 || status == 502 || status == 503 || status == 504;
	}

	private long retryAfter(HttpHeaders headers) {
		String value = headers == null ? null : headers.getFirst(HttpHeaders.RETRY_AFTER);
		if (value == null) {
			return 0;
		}
		value = value.trim();
		if (value.matches("[0-9]+")) {
			try {
				return Math.multiplyExact(Long.parseLong(value), 1_000_000_000L);
			} catch (ArithmeticException | NumberFormatException e) {
				return Long.MAX_VALUE;
			}
		}
		try {
			long date = headers.getFirstDate(HttpHeaders.RETRY_AFTER);
			Instant deadline = Instant.ofEpochMilli(date);
			Instant now = clock.instant();
			return deadline.isAfter(now) ? Duration.between(now, deadline).toNanos() : 0;
		} catch (ArithmeticException e) {
			return Long.MAX_VALUE;
		} catch (IllegalArgumentException e) {
			log.debug("Некорректный Retry-After, используется backoff");
			return 0;
		}
	}

	private long remaining(long started, long budget) {
		return budget - (nanoTime.getAsLong() - started);
	}

	private void await(long delay, long started, long budget, long reserve, int appId,
			RestClientException failure) {
		long waitStarted = nanoTime.getAsLong();
		long left = delay;
		while (left > 0) {
			checkInterrupted(appId);
			if (left > remaining(started, budget) - reserve) {
				throw failure;
			}
			waitFor(Duration.ofNanos(left), appId);
			left = delay - (nanoTime.getAsLong() - waitStarted);
		}
		checkInterrupted(appId);
	}

	private void waitFor(Duration duration, int appId) {
		try {
			waitStrategy.await(duration);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new SteamApiException("Прервано ожидание HTTP retry/cooldown для appId=" + appId, e);
		}
	}

	private void checkInterrupted(int appId) {
		if (Thread.currentThread().isInterrupted()) {
			throw new SteamApiException("HTTP retry прерван для appId=" + appId,
					new InterruptedException("Interrupt flag установлен"));
		}
	}

	/** Прерываемое ожидание, подменяемое тестовым временем без реальных задержек. */
	@FunctionalInterface
	public interface WaitStrategy {
		/**
		 * Ожидает указанную длительность; executor перепроверяет время после возврата.
		 *
		 * @param duration запрошенная пауза
		 * @throws InterruptedException если ожидание прервано
		 */
		void await(Duration duration) throws InterruptedException;
	}
}
