package io.github.solar.parser.runner;

import io.github.solar.parser.service.ParsingResult;
import io.github.solar.parser.service.SteamPriceParsingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.stereotype.Component;

/**
 * Однократный запуск парсера с управляемым завершением процесса (в том числе режим K8s CronJob).
 * Результат формирует и журналирует сервис; runner выбирает exit code и закрывает Spring-контекст.
 */
@Component
@Slf4j
@RequiredArgsConstructor
@ConditionalOnProperty(name = "steam.parser.run-once", havingValue = "true")
public class RunOnceParserRunner implements ApplicationRunner {

	private final SteamPriceParsingService parsingService;
	private final ConfigurableApplicationContext applicationContext;

	/**
	 * Выполняет один обход и завершает процесс после закрытия контекста.
	 * Код 0 соответствует COMPLETED без failed, включая пустой список и штатные пропуски;
	 * технические ошибки или досрочная остановка дают код 1.
	 *
	 * @param args параметры запуска Spring Boot
	 */
	@Override
	public void run(ApplicationArguments args) {
		log.info("Запуск парсера в режиме однократного выполнения (K8s CronJob)");
		ParsingResult result = parsingService.parseAndPublishAll();
		int resultExitCode = result.getStopReason() == ParsingResult.StopReason.COMPLETED
				&& result.getFailed() == 0 ? 0 : 1;
		// Spring close использует interruptible lock: сохраняем прерывание, не мешая закрытию контекста.
		boolean interrupted = Thread.interrupted();
		int exitCode;
		try {
			exitCode = SpringApplication.exit(applicationContext, () -> resultExitCode);
		} finally {
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}
		System.exit(exitCode);
	}
}
