package io.github.solar.parser.client;

import com.sun.net.httpserver.HttpServer;
import io.github.solar.parser.config.ParserBeanConfig;
import io.github.solar.parser.config.SteamParserProperties;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Проверяет фактические ограничения production JDK transport на управляемом локальном сервере. */
@Timeout(3)
class JdkSteamTransportTest {

	/** Проверяет startup-флаг именно текущей тестовой JVM до создания первого HTTP client. */
	@BeforeAll
	static void verifyStartupTransportConfiguration() {
		assertThat(System.getProperty("jdk.httpclient.redirects.retrylimit")).isEqualTo("1");
		assertThat(java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments())
				.contains("-Djdk.httpclient.redirects.retrylimit=1");
	}

	/** Проверяет одну фактическую HTTP-отправку при TCP reset после получения заголовков запроса. */
	@Test
	void shouldSendOneRequest_WhenConnectionIsReset() throws Exception {
		// Given — локальный TCP-сервер считает полные HTTP-запросы и закрывает соединение через RST
		var requests = new AtomicInteger();
		var serverFailure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
		try (var server = new java.net.ServerSocket(); var worker = Executors.newVirtualThreadPerTaskExecutor()) {
			server.bind(new InetSocketAddress("127.0.0.1", 0));
			worker.submit(() -> {
				while (!server.isClosed()) {
					try (var socket = server.accept()) {
						socket.setSoTimeout(1000);
						int state = 0;
						while (state < 4) {
							int value = socket.getInputStream().read();
							if (value < 0) break;
							state = value == (state % 2 == 0 ? '\r' : '\n') ? state + 1 : 0;
						}
						if (state == 4) requests.incrementAndGet();
						socket.setSoLinger(true, 0);
					} catch (java.io.IOException e) {
						if (!server.isClosed()) serverFailure.set(e);
					}
				}
			});
			try {
				var properties = new SteamParserProperties();
				properties.getHttp().setConnectTimeout(Duration.ofMillis(100));
				properties.getHttp().setReadTimeout(Duration.ofMillis(300));
				var client = new ParserBeanConfig().steamRestClient(properties);

				// When — один вызов RestClient должен дать одну сетевую отправку
				var failure = catchThrowable(() -> client.get()
						.uri("http://127.0.0.1:" + server.getLocalPort() + "/api/appdetails")
						.retrieve().body(String.class));

				// Then — ошибка не скрыта, transport не повторяет HTTP-запрос
				assertThat(failure).isInstanceOf(org.springframework.web.client.RestClientException.class);
				assertThat(requests.get()).isEqualTo(1);
				assertThat(serverFailure.get()).isNull();
			} finally { server.close(); }
		}
	}

	/** Проверяет timeout заголовков/тела и фактическое число отправок при преждевременном EOF. */
	@ParameterizedTest
	@ValueSource(strings = {"headers", "body", "slow-body", "eof"})
	void shouldBoundResponseWait_WhenServerDoesNotCompleteResponse(String mode) throws Exception {
		// Given — сервер освобождается явно; тест не использует sleep или внешнюю сеть
		var release = new CountDownLatch(1);
		var requests = new AtomicInteger();
		var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		try (var handlers = Executors.newVirtualThreadPerTaskExecutor();
			 var writer = Executors.newSingleThreadScheduledExecutor()) {
			server.setExecutor(handlers);
			server.createContext("/api/appdetails", exchange -> {
				requests.incrementAndGet();
				if (mode.equals("eof")) {
					exchange.close();
					return;
				}
				try {
					if (!mode.equals("headers")) {
						exchange.sendResponseHeaders(200, 0);
						exchange.getResponseBody().write('{');
						exchange.getResponseBody().flush();
						if (mode.equals("slow-body")) {
							writer.scheduleAtFixedRate(() -> {
								try {
									exchange.getResponseBody().write(' ');
									exchange.getResponseBody().flush();
								} catch (java.io.IOException e) { release.countDown(); }
							}, 50, 50, TimeUnit.MILLISECONDS);
						}
					}
					release.await(5, TimeUnit.SECONDS);
				} catch (InterruptedException e) { Thread.currentThread().interrupt(); }
				finally { exchange.close(); }
			});
			server.start();
			try {
				var properties = new SteamParserProperties();
				properties.getHttp().setConnectTimeout(Duration.ofMillis(100));
				properties.getHttp().setReadTimeout(Duration.ofMillis(300));
				var client = new ParserBeanConfig().steamRestClient(properties);

				// When — используется production factory, включая чтение всего тела
				var failure = catchThrowable(() -> client.get().uri("http://127.0.0.1:" + server.getAddress().getPort()
						+ "/api/appdetails").retrieve().body(String.class));

				// Then — каждый режим должен завершаться транспортной ошибкой, не успешным усечённым телом
				assertThat(failure).as(mode).isNotNull();
				assertThat(requests.get()).isEqualTo(1);
			} finally {
				release.countDown();
				server.stop(0);
				writer.shutdownNow();
			}
		}
	}
}
