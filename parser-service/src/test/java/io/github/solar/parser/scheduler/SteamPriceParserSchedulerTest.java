package io.github.solar.parser.scheduler;

import io.github.solar.parser.support.ParserProcessSupport;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Проверяет повторный запуск реального Scheduler и оркестратора без System.exit в JUnit-процессе.
 */
class SteamPriceParserSchedulerTest {

	/**
	 * Проверяет новый полный обход после локальной ошибки Steam и окончательного отказа Kafka.
	 */
	@ParameterizedTest
	@CsvSource(delimiter = '|', value = {
			"RATE | 1 | 1 | RATE_LIMITED | [220, 570, 220, 570, 730] | [steam-220, steam-220, steam-570, steam-730]",
			"STEAM | 2 | 0 | COMPLETED | [220, 570, 730, 220, 570, 730] | [steam-220, steam-730, steam-220, steam-570, steam-730]",
			"KAFKA | 1 | 1 | KAFKA_FAILURE | [220, 570, 220, 570, 730] | [steam-220, steam-570, steam-220, steam-570, steam-730]"
	})
	void shouldStartFreshRunWithoutExiting_WhenPreviousRunFailed(String firstFailure, int published,
			int notProcessed, String stopReason, String requests, String publications) throws Exception {
		// Given — ошибка возникнет во второй позиции только первого обхода

		// When — Scheduler вызывается дважды в изолированной JVM
		var process = ParserProcessSupport.launch("scheduler", firstFailure);

		// Then — оба вызова вернулись, счётчики и причина первого обхода не загрязняют второй
		assertThat(process.exitCode()).as("Вывод дочерней JVM:%n%s", process.output()).isZero();
		assertThat(process.output()).contains("SCHEDULER_FINISHED",
				"SCHEDULER_RESULTS=[ParsingResult(published=" + published + ", skipped=0, failed=1, notProcessed="
						+ notProcessed + ", stopReason=" + stopReason + "), "
						+ "ParsingResult(published=3, skipped=0, failed=0, notProcessed=0, stopReason=COMPLETED)]",
				"SCHEDULER_REQUESTS=" + requests, "SCHEDULER_PUBLICATIONS=" + publications);
	}
}
