package io.github.solar.parser.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.client.SteamApiClient;
import io.github.solar.parser.config.ParserBeanConfig;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.dto.SteamAppData;
import io.github.solar.parser.kafka.RawPriceProducer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Проверяет остановку обхода при реальном прерывании блокирующих операций рабочего потока.
 */
@ExtendWith(MockitoExtension.class)
class SteamPriceParsingInterruptionTest {

	@Mock
	private SteamApiClient steamApiClient;

	@Mock
	private RawPriceProducer rawPriceProducer;

	@Mock
	private KafkaTemplate<String, ProductPriceMessage> kafkaTemplate;

	/**
	 * Проверяет, что прерывание до старта оставляет все позиции необработанными.
	 */
	@Test
	void shouldLeaveAllPositionsNotProcessed_WhenInterruptedBeforeRun() {
		// Given — flag установлен до первого запроса
		var service = new SteamPriceParsingService(steamApiClient, rawPriceProducer, properties());
		Thread.currentThread().interrupt();
		try {
			// When — обход не должен начинать работу
			ParsingResult result = service.parseAndPublishAll();

			// Then — нет текущей ошибочной позиции, flag сохранён
			assertThat(result).isEqualTo(new ParsingResult(0, 0, 0, 3, ParsingResult.StopReason.INTERRUPTED));
			assertThat(Thread.currentThread().isInterrupted()).isTrue();
			verify(steamApiClient, never()).fetchAppDetails(org.mockito.ArgumentMatchers.anyInt());
			verify(rawPriceProducer, never()).publish(any());
		} finally {
			// Изолируем interrupt flag тестового потока от следующих тестов JUnit.
			Thread.interrupted();
		}
	}

	/**
	 * Проверяет прерывание именно межигровой задержки с сохранением предыдущей публикации.
	 */
	@Test
	void shouldKeepPublishedAndLeaveRemainingNotProcessed_WhenDelayIsInterrupted() throws Exception {
		// Given — после первой игры сервис входит в реальную задержку
		var properties = properties();
		properties.setRequestDelayMs(30_000);
		var published = new CountDownLatch(1);
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(freeApp(220)));
		org.mockito.Mockito.doAnswer(invocation -> {
			published.countDown();
			return null;
		}).when(rawPriceProducer).publish(any());
		var service = new SteamPriceParsingService(steamApiClient, rawPriceProducer, properties);

		// When — interrupt отправляется только после входа в Thread.sleep
		ParsingResult result = interruptAtBoundary(service, published,
				thread -> thread.getState() == Thread.State.TIMED_WAITING
						&& hasFrame(thread, "java.lang.Thread", "sleep"));

		// Then — завершённая позиция не становится failed, оставшиеся не запрашиваются
		assertThat(result).isEqualTo(new ParsingResult(1, 0, 0, 2, ParsingResult.StopReason.INTERRUPTED));
		verify(rawPriceProducer).publish(any());
		verify(steamApiClient, never()).fetchAppDetails(570);
		verify(steamApiClient, never()).fetchAppDetails(730);
	}

	/**
	 * Проверяет реальный RestClient из production-конфигурации при ожидании заголовков и тела HTTP.
	 */
	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	void shouldFailCurrentAndStop_WhenHttpWaitIsInterrupted(boolean waitingForBody) throws Exception {
		// Given — сервер удерживает ответ второй игры до явного разрешения теста
		var blocked = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		var requested = new CopyOnWriteArrayList<Integer>();
		var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		try (var handlers = Executors.newVirtualThreadPerTaskExecutor()) {
			server.setExecutor(handlers);
			server.createContext("/api/appdetails", exchange -> {
				int appId = exchange.getRequestURI().getQuery().contains("appids=220") ? 220 : 570;
				requested.add(appId);
				byte[] body = ("{\"" + appId + "\":{\"success\":true,\"data\":{\"steam_appid\":"
						+ appId + ",\"is_free\":true}}}").getBytes(StandardCharsets.UTF_8);
				try {
					if (appId == 570) {
						if (waitingForBody) {
							exchange.sendResponseHeaders(200, body.length);
							exchange.getResponseBody().write(body, 0, 1);
							exchange.getResponseBody().flush();
						}
						blocked.countDown();
						if (!release.await(10, TimeUnit.SECONDS)) {
							throw new java.io.IOException("HTTP test response was not released");
						}
					}
					if (appId != 570 || !waitingForBody) {
						exchange.sendResponseHeaders(200, body.length);
						exchange.getResponseBody().write(body);
					} else {
						exchange.getResponseBody().write(body, 1, body.length - 1);
					}
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					throw new java.io.IOException("HTTP test handler interrupted", e);
				} finally {
					exchange.close();
				}
			});
			server.start();
			try {
				var properties = properties();
				properties.setApiBaseUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/api/appdetails");
				var config = new ParserBeanConfig();
				var restClient = config.steamRestClient(properties);
				var client = new SteamApiClient(config.steamHttpRetryExecutor(restClient, properties),
						new ObjectMapper(), properties);
				var service = new SteamPriceParsingService(client, rawPriceProducer, properties);

				// When — прерывание после получения запроса сервером и блокировки клиента
				ParsingResult result = interruptAtBoundary(service, blocked, thread -> waitingForBody
						? hasFrame(thread, "jdk.internal.net.http.ResponseSubscribers$HttpResponseInputStream", "read")
						: thread.getState() == Thread.State.WAITING);

				// Then — первая публикация сохранена, текущая позиция failed, последняя не начата
				assertThat(result).isEqualTo(new ParsingResult(1, 0, 1, 1, ParsingResult.StopReason.INTERRUPTED));
				assertThat(requested).containsExactly(220, 570);
				verify(rawPriceProducer).publish(any());
			} finally {
				release.countDown();
				server.stop(0);
			}
		}
	}

	/**
	 * Проверяет полный путь через настоящий RawPriceProducer и блокирующий future подтверждения.
	 */
	@Test
	void shouldReturnInterruptedInsteadOfKafkaFailure_WhenConfirmationWaitIsInterrupted() throws Exception {
		// Given — первая публикация подтверждена, подтверждение второй остаётся незавершённым
		var blocked = new CountDownLatch(1);
		var confirmation = new CompletableFuture<SendResult<String, ProductPriceMessage>>() {
			@Override
			public SendResult<String, ProductPriceMessage> get() throws InterruptedException, ExecutionException {
				blocked.countDown();
				return super.get();
			}
		};
		var properties = properties();
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(freeApp(220)));
		when(steamApiClient.fetchAppDetails(570)).thenReturn(Optional.of(freeApp(570)));
		when(kafkaTemplate.send(any(String.class), any(String.class), any(ProductPriceMessage.class)))
				.thenReturn(CompletableFuture.completedFuture(null)).thenReturn(confirmation);
		var producer = new RawPriceProducer(kafkaTemplate, properties);
		var service = new SteamPriceParsingService(steamApiClient, producer, properties);

		// When — interrupt отправляется во время get незавершённого подтверждения
		ParsingResult result = interruptAtBoundary(service, blocked, thread -> thread.getState() == Thread.State.WAITING);

		// Then — прерывание имеет отдельную причину, нет следующего запроса и повторных отправок
		assertThat(result).isEqualTo(new ParsingResult(1, 0, 1, 1, ParsingResult.StopReason.INTERRUPTED));
		verify(steamApiClient, never()).fetchAppDetails(730);
		var messages = ArgumentCaptor.forClass(ProductPriceMessage.class);
		verify(kafkaTemplate, times(2)).send(any(String.class), any(String.class), messages.capture());
		assertThat(messages.getAllValues()).extracting(ProductPriceMessage::getExternalId)
				.containsExactly("steam-220", "steam-570");
	}

	/**
	 * Прерывает отдельный поток только на заданной границе и проверяет flag после возврата сервиса.
	 */
	private ParsingResult interruptAtBoundary(SteamPriceParsingService service, CountDownLatch boundary,
			Predicate<Thread> isBlocked) throws Exception {
		var result = new AtomicReference<ParsingResult>();
		var failure = new AtomicReference<Throwable>();
		var interrupted = new AtomicBoolean();
		var worker = new Thread(() -> {
			try {
				result.set(service.parseAndPublishAll());
			} catch (Throwable e) {
				failure.set(e);
			} finally {
				interrupted.set(Thread.currentThread().isInterrupted());
			}
		}, "parser-interruption-test");
		worker.setDaemon(true);
		worker.start();
		try {
			assertThat(boundary.await(5, TimeUnit.SECONDS)).as("Рабочий поток достиг границы ожидания").isTrue();
			await().atMost(Duration.ofSeconds(5)).until(() -> isBlocked.test(worker));
			worker.interrupt();
			worker.join(5_000);
			assertThat(worker.isAlive()).as("Обход завершился после interrupt").isFalse();
			assertThat(failure.get()).isNull();
			assertThat(interrupted.get()).as("Interrupt flag сохранён после возврата сервиса").isTrue();
			return result.get();
		} finally {
			worker.interrupt();
			worker.join(5_000);
		}
	}

	private static boolean hasFrame(Thread thread, String className, String methodName) {
		return java.util.Arrays.stream(thread.getStackTrace())
				.anyMatch(frame -> frame.getClassName().equals(className) && frame.getMethodName().equals(methodName));
	}

	private static SteamParserProperties properties() {
		var properties = new SteamParserProperties();
		properties.setAppIds(List.of(220, 570, 730));
		properties.setRequestDelayMs(0);
		return properties;
	}

	private static SteamAppData freeApp(int appId) {
		var data = new SteamAppData();
		data.setSteamAppId(appId);
		data.setFree(true);
		return data;
	}
}
