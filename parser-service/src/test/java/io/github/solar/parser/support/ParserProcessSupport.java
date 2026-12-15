package io.github.solar.parser.support;

import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.client.SteamApiClient;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.dto.SteamAppData;
import io.github.solar.parser.exception.PricePublishingException;
import io.github.solar.parser.exception.SteamApiException;
import io.github.solar.parser.kafka.RawPriceProducer;
import io.github.solar.parser.runner.RunOnceParserRunner;
import io.github.solar.parser.scheduler.SteamPriceParserScheduler;
import io.github.solar.parser.service.ParsingResult;
import io.github.solar.parser.service.SteamPriceParsingService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.support.GenericApplicationContext;

import java.io.File;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Минимальный test-only запуск настоящих RunOnce и Scheduler в изолированной JVM без внешних сервисов.
 */
public final class ParserProcessSupport {

	private static final Logger log = LoggerFactory.getLogger(ParserProcessSupport.class);

	private ParserProcessSupport() {
	}

	/**
	 * Запускает отдельную JVM на том же Java toolchain и test runtime classpath, что и JUnit.
	 *
	 * @param arguments режим и параметры тестового сценария
	 * @return фактический exit status и объединённый вывод дочернего процесса
	 * @throws Exception если процесс не удалось запустить или дождаться его завершения
	 */
	public static ProcessResult launch(String... arguments) throws Exception {
		var classpath = new LinkedHashSet<>(Arrays.asList(System.getProperty("java.class.path").split(File.pathSeparator)));
		for (ClassLoader loader = ParserProcessSupport.class.getClassLoader(); loader != null; loader = loader.getParent()) {
			if (loader instanceof URLClassLoader urls) {
				for (var url : urls.getURLs()) {
					if ("file".equals(url.getProtocol())) {
						classpath.add(Path.of(url.toURI()).toString());
					}
				}
			}
		}
		var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
				"-cp", String.join(File.pathSeparator, classpath), ParserProcessSupport.class.getName()));
		command.addAll(List.of(arguments));
		Path output = Files.createTempFile("bug-03-parser-process-", ".log");
		Process process = null;
		try {
			process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
			if (!process.waitFor(20, TimeUnit.SECONDS)) {
				throw new AssertionError("Дочерний процесс не завершился:\n" + Files.readString(output));
			}
			return new ProcessResult(process.exitValue(), Files.readString(output));
		} finally {
			if (process != null && process.isAlive()) {
				process.destroyForcibly();
				process.waitFor(5, TimeUnit.SECONDS);
			}
			Files.deleteIfExists(output);
		}
	}

	/**
	 * Entry point только дочернего процесса; в JUnit-процессе этот метод не вызывается.
	 *
	 * @param args режим RunOnce с результатом или сценарием либо Scheduler с видом первой ошибки
	 */
	public static void main(String[] args) {
		if ("run-once".equals(args[0])) {
			var result = new ParsingResult(Integer.parseInt(args[1]), Integer.parseInt(args[2]),
					Integer.parseInt(args[3]), Integer.parseInt(args[4]), ParsingResult.StopReason.valueOf(args[5]));
			var service = new SteamPriceParsingService(null, null, null) {
				@Override
				public ParsingResult parseAndPublishAll() {
					log.info("RUN_ONCE_SERVICE_CALLED");
					return result;
				}
			};
			runOnce(service);
		} else if ("run-once-observed".equals(args[0])) {
			runOnce(observedService(args[1]));
		} else if ("scheduler".equals(args[0])) {
			runScheduler(args[1]);
		} else {
			throw new IllegalArgumentException("Неизвестный тестовый режим: " + args[0]);
		}
	}

	private static void runOnce(SteamPriceParsingService service) {
		try (var context = new GenericApplicationContext()) {
			context.addApplicationListener(event -> {
				if (event instanceof ContextClosedEvent) {
					log.info("RUN_ONCE_CONTEXT_CLOSED");
				}
			});
			context.refresh();
			new RunOnceParserRunner(service, context).run(new DefaultApplicationArguments());
			throw new AssertionError("RunOnce вернулся без завершения процесса");
		}
	}

	private static SteamPriceParsingService observedService(String scenario) {
		var properties = new SteamParserProperties();
		properties.setAppIds("KAFKA".equals(scenario) ? List.of(220, 570, 730, 440) : List.of(220, 570, 730));
		properties.setRequestDelayMs(0);
		var client = new SteamApiClient(null, null, properties) {
			@Override
			public Optional<SteamAppData> fetchAppDetails(int appId) {
				if (appId == 570) {
					if ("RATE".equals(scenario)) { throw new io.github.solar.parser.exception.SteamRateLimitedException(appId, true, new SteamApiException("rate")); }
					if ("STEAM".equals(scenario)) {
						throw new SteamApiException("Steam failure: appId=" + appId);
					}
					return Optional.empty();
				}
				var data = new SteamAppData();
				data.setSteamAppId(appId);
				data.setFree(true);
				return Optional.of(data);
			}
		};
		var producer = new RawPriceProducer(null, properties) {
			@Override
			public void publish(ProductPriceMessage message) {
				if ("KAFKA".equals(scenario) && "steam-730".equals(message.getExternalId())) {
					throw new PricePublishingException("Kafka failure", new IllegalStateException("Kafka unavailable"));
				}
			}
		};
		if ("INTERRUPTED".equals(scenario)) {
			Thread.currentThread().interrupt();
		}
		return new SteamPriceParsingService(client, producer, properties);
	}

	private static void runScheduler(String firstFailure) {
		var properties = new SteamParserProperties();
		properties.setAppIds(List.of(220, 570, 730));
		properties.setRequestDelayMs(0);
		var requests = new ArrayList<Integer>();
		var publications = new ArrayList<String>();
		var results = new ArrayList<ParsingResult>();
		var client = new SteamApiClient(null, null, properties) {
			@Override
			public Optional<SteamAppData> fetchAppDetails(int appId) {
				requests.add(appId);
				if ("RATE".equals(firstFailure) && requests.size() == 2) { throw new io.github.solar.parser.exception.SteamRateLimitedException(appId,true,new SteamApiException("rate")); }
				if ("STEAM".equals(firstFailure) && requests.size() == 2) {
					throw new SteamApiException("First run Steam failure: appId=" + appId);
				}
				var data = new SteamAppData();
				data.setSteamAppId(appId);
				data.setFree(true);
				return Optional.of(data);
			}
		};
		var producer = new RawPriceProducer(null, properties) {
			@Override
			public void publish(ProductPriceMessage message) {
				publications.add(message.getExternalId());
				if ("KAFKA".equals(firstFailure) && publications.size() == 2) {
					throw new PricePublishingException("First run Kafka failure", new IllegalStateException("Kafka unavailable"));
				}
			}
		};
		var service = new SteamPriceParsingService(client, producer, properties) {
			@Override
			public ParsingResult parseAndPublishAll() {
				ParsingResult result = super.parseAndPublishAll();
				results.add(result);
				return result;
			}
		};
		var scheduler = new SteamPriceParserScheduler(service);
		scheduler.scheduledParse();
		scheduler.scheduledParse();
		log.info("SCHEDULER_RESULTS={}", results);
		log.info("SCHEDULER_REQUESTS={}", requests);
		log.info("SCHEDULER_PUBLICATIONS={}", publications);
		log.info("SCHEDULER_FINISHED");
	}

	/**
	 * Наблюдаемый итог отдельной JVM без перехвата System.exit в JUnit.
	 *
	 * @param exitCode фактический exit status
	 * @param output объединённый stdout/stderr
	 */
	public record ProcessResult(int exitCode, String output) {
	}
}
