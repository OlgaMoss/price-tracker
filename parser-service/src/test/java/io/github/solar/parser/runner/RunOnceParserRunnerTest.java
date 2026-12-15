package io.github.solar.parser.runner;

import io.github.solar.parser.support.ParserProcessSupport;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Проверяет exit status RunOnce в дочерних JVM и итоговый журнал реального оркестратора.
 */
class RunOnceParserRunnerTest {

	/**
	 * Проверяет код завершения для успеха, пропусков, технических ошибок, прерывания и пустого списка.
	 */
	@ParameterizedTest(name = "{0}: exit code {6}")
	@CsvSource({
			"success,       3, 0, 0, 0, COMPLETED,     0",
			"rateLimited, 1, 0, 1, 1, RATE_LIMITED, 1",
			"onlySkipped,   0, 3, 0, 0, COMPLETED,     0",
			"steamFailure,  2, 0, 1, 0, COMPLETED,     1",
			"kafkaFailure,  1, 0, 1, 1, KAFKA_FAILURE, 1",
			"interruption,  0, 0, 0, 3, INTERRUPTED,   1",
			"unexpected,    0, 0, 0, 3, UNEXPECTED_FAILURE, 1",
			"emptyList,     0, 0, 0, 0, COMPLETED,     0"
	})
	void shouldExitAccordingToResult_WhenRunOnceFinishes(String scenario, int published, int skipped,
			int failed, int notProcessed, String stopReason, int expectedExitCode) throws Exception {
		// Given — известный результат сервиса для одного управляемого обхода
		String[] arguments = {"run-once", "" + published, "" + skipped, "" + failed, "" + notProcessed, stopReason};

		// When — System.exit выполняется исключительно в дочерней JVM
		var process = ParserProcessSupport.launch(arguments);

		// Then — контекст закрыт, сервис вызван один раз, exit status соответствует результату
		assertThat(process.output()).contains("RUN_ONCE_CONTEXT_CLOSED");
		assertThat(process.output().lines().filter(line -> line.contains("RUN_ONCE_SERVICE_CALLED")).count()).isEqualTo(1);
		assertThat(process.exitCode()).as("Сценарий %s; вывод дочерней JVM:%n%s", scenario, process.output())
				.isEqualTo(expectedExitCode);
	}

	/**
	 * Проверяет сохранение счётчиков и причины в журнале сервиса при запуске через RunOnce.
	 */
	@ParameterizedTest
	@CsvSource({
			"STEAM,       2, 0, 1, 0, COMPLETED",
			"RATE, 1, 0, 1, 1, RATE_LIMITED",
			"KAFKA,       1, 1, 1, 1, KAFKA_FAILURE",
			"INTERRUPTED, 0, 0, 0, 3, INTERRUPTED"
	})
	void shouldPreserveServiceSummary_WhenRunOnceUsesResult(String scenario, int published, int skipped,
			int failed, int notProcessed, String stopReason) throws Exception {
		// Given — реальный сервис с контролируемой локальной ошибкой либо остановкой
		String[] arguments = {"run-once-observed", scenario};

		// When — RunOnce использует результат сервиса для завершения дочерней JVM
		var process = ParserProcessSupport.launch(arguments);

		// Then — итог один раз журналирует сервис, счётчики и причина сохранены полностью
		assertThat(process.exitCode()).as("Вывод дочерней JVM:%n%s", process.output()).isEqualTo(1);
		assertThat(process.output()).contains("RUN_ONCE_CONTEXT_CLOSED");
		var summaries = process.output().lines().filter(line -> line.contains("published=")).toList();
		assertThat(summaries).singleElement().satisfies(line -> assertThat(line)
				.contains("SteamPriceParsingService", "published=" + published, "skipped=" + skipped,
						"failed=" + failed, "notProcessed=" + notProcessed, "stopReason=" + stopReason));
	}
}
