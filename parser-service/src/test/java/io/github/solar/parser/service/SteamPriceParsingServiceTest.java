package io.github.solar.parser.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.client.SteamApiClient;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.dto.SteamAppData;
import io.github.solar.parser.dto.SteamPriceOverview;
import io.github.solar.parser.exception.PricePublishingException;
import io.github.solar.parser.exception.SteamApiException;
import io.github.solar.parser.kafka.RawPriceProducer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.util.List;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.doAnswer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Unit-тесты оркестратора парсинга {@link SteamPriceParsingService}.
 */
@ExtendWith({MockitoExtension.class, OutputCaptureExtension.class})
@DisplayName("SteamPriceParsingService")
class SteamPriceParsingServiceTest {

	@Mock
	private SteamApiClient steamApiClient;

	@Mock
	private RawPriceProducer rawPriceProducer;

	@Mock
	private SteamParserProperties properties;

	@InjectMocks
	private SteamPriceParsingService parsingService;

	/**
	 * Проверяет новый результат с нулевыми счётчиками для пустого обхода после технической ошибки.
	 */
	@Test
	void shouldReturnNewZeroCounters_WhenEmptyRunFollowsFailedRun() {
		// Given — первый обход завершается локальной ошибкой, следующий список пуст
		when(properties.getAppIds()).thenReturn(List.of(220)).thenReturn(List.of());
		when(steamApiClient.fetchAppDetails(220)).thenThrow(new SteamApiException("Steam unavailable"));

		// When — один экземпляр сервиса выполняет два независимых обхода
		ParsingResult first = parsingService.parseAndPublishAll();
		ParsingResult second = parsingService.parseAndPublishAll();

		// Then — результат новый, прежняя ошибка не попала в счётчики следующего обхода
		assertThat(first).isEqualTo(new ParsingResult(0, 0, 1, 0, ParsingResult.StopReason.COMPLETED));
		assertThat(second).isNotSameAs(first)
				.isEqualTo(new ParsingResult(0, 0, 0, 0, ParsingResult.StopReason.COMPLETED));
		verify(steamApiClient).fetchAppDetails(220);
		verify(rawPriceProducer, never()).publish(any());
	}

	/**
	 * Проверяет остановку при неожиданной ошибке без подмены успешным завершением.
	 */
	@Test
	void shouldStopWithUnexpectedFailure_WhenUnexpectedRuntimeExceptionOccurs(CapturedOutput output) {
		// Given — ошибка кода не относится к локальным ошибкам Steam
		when(properties.getAppIds()).thenReturn(List.of(220, 570));
		when(steamApiClient.fetchAppDetails(220)).thenThrow(new IllegalStateException("Unexpected client failure"));

		// When — обход останавливается на текущей позиции
		ParsingResult result = parsingService.parseAndPublishAll();

		// Then — причина и остаток сохранены, следующая игра не запрошена
		assertThat(result).isEqualTo(new ParsingResult(0, 0, 1, 1, ParsingResult.StopReason.UNEXPECTED_FAILURE));
		assertThat(output.getAll()).contains("appId=220", "Unexpected client failure");
		verify(steamApiClient, never()).fetchAppDetails(570);
		verify(rawPriceProducer, never()).publish(any());
	}

	/**
	 * Проверяет продолжение обхода после локальной ошибки Steam в середине списка.
	 */
	@Test
	void shouldPublishNextGame_WhenSteamFailsInMiddle() {
		// Given — первая игра корректна, запрос второй завершается технической ошибкой
		when(properties.getAppIds()).thenReturn(List.of(220, 570, 730));
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(freeApp(220, "First game")));
		when(steamApiClient.fetchAppDetails(570)).thenThrow(new SteamApiException("Steam unavailable: appId=570"));
		when(steamApiClient.fetchAppDetails(730)).thenReturn(Optional.of(freeApp(730, "Next game")));

		// When — локальная ошибка не должна выходить из обхода
		Throwable error = catchThrowable(parsingService::parseAndPublishAll);

		// Then — следующая игра обработана, каждая успешная позиция опубликована один раз
		verify(steamApiClient).fetchAppDetails(730);
		ArgumentCaptor<ProductPriceMessage> messages = ArgumentCaptor.forClass(ProductPriceMessage.class);
		verify(rawPriceProducer, times(2)).publish(messages.capture());
		assertThat(messages.getAllValues()).extracting(ProductPriceMessage::getExternalId)
				.containsExactly("steam-220", "steam-730");
		assertThat(error).isNull();
	}

	/**
	 * Проверяет отдельный учёт публикации, штатного пропуска и неполной цены BUG-01.
	 */
	@Test
	void shouldReturnAllCounters_WhenPublishedSkippedAndFailedPositionsPresent() throws Exception {
		// Given — три позиции с разными исходами, обход должен дойти до конца
		when(properties.getAppIds()).thenReturn(List.of(220, 570, 730));
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(freeApp(220, "Published game")));
		when(steamApiClient.fetchAppDetails(570)).thenReturn(Optional.empty());
		when(steamApiClient.fetchAppDetails(730)).thenReturn(Optional.of(incompletePaidApp("missing")));

		// When — выполнение обхода с типизированным результатом
		ParsingResult result = parsingService.parseAndPublishAll();

		// Then — каждая позиция учтена ровно один раз, необработанных позиций нет
		assertThat(result).as("Обход должен возвращать результат с четырьмя счётчиками").isNotNull();
		assertThat(result).extracting(ParsingResult::getPublished, ParsingResult::getSkipped,
				ParsingResult::getFailed, ParsingResult::getNotProcessed)
				.containsExactly(1, 1, 1, 0);
		assertThat(result.getStopReason()).isEqualTo(ParsingResult.StopReason.COMPLETED);
		verify(rawPriceProducer).publish(any(ProductPriceMessage.class));
	}

	/**
	 * Проверяет управляемую остановку после отказа Kafka без запросов оставшихся игр.
	 */
	@Test
	void shouldStopWithoutRequestingRemainingGames_WhenKafkaFailsInMiddle() {
		// Given — первая публикация успешна, вторая завершается окончательным отказом
		when(properties.getAppIds()).thenReturn(List.of(220, 570, 730, 440));
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(freeApp(220, "Published game")));
		when(steamApiClient.fetchAppDetails(570)).thenReturn(Optional.of(freeApp(570, "Failed game")));
		doAnswer(invocation -> {
			ProductPriceMessage message = invocation.getArgument(0);
			if ("steam-570".equals(message.getExternalId())) {
				throw new PricePublishingException("Kafka unavailable: steam-570", new IllegalStateException("outage"));
			}
			return null;
		}).when(rawPriceProducer).publish(any(ProductPriceMessage.class));

		// When — окончательный отказ должен завершать обход управляемо
		Throwable error = catchThrowable(parsingService::parseAndPublishAll);

		// Then — следующие запросы не начаты, успешная позиция не публикуется повторно
		verify(steamApiClient, never()).fetchAppDetails(730);
		verify(steamApiClient, never()).fetchAppDetails(440);
		ArgumentCaptor<ProductPriceMessage> messages = ArgumentCaptor.forClass(ProductPriceMessage.class);
		verify(rawPriceProducer, times(2)).publish(messages.capture());
		assertThat(messages.getAllValues()).extracting(ProductPriceMessage::getExternalId)
				.containsExactly("steam-220", "steam-570");
		assertThat(error).as("Отказ Kafka должен быть отражён в результате обхода").isNull();
	}

	/**
	 * Проверяет четыре ненулевых счётчика при остановке смешанного обхода из-за Kafka.
	 */
	@Test
	void shouldCountRemainingPositions_WhenKafkaStopsMixedRun() throws Exception {
		// Given — публикация, пропуск, неполная цена, отказ Kafka и две не начатые позиции
		when(properties.getAppIds()).thenReturn(List.of(220, 570, 730, 440, 400, 500));
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(freeApp(220, "Published game")));
		when(steamApiClient.fetchAppDetails(570)).thenReturn(Optional.empty());
		when(steamApiClient.fetchAppDetails(730)).thenReturn(Optional.of(incompletePaidApp("missing")));
		when(steamApiClient.fetchAppDetails(440)).thenReturn(Optional.of(freeApp(440, "Failed publication")));
		doAnswer(invocation -> {
			ProductPriceMessage message = invocation.getArgument(0);
			if ("steam-440".equals(message.getExternalId())) {
				throw new PricePublishingException("Kafka unavailable: steam-440", new IllegalStateException("outage"));
			}
			return null;
		}).when(rawPriceProducer).publish(any(ProductPriceMessage.class));

		// When — управляемая остановка с типизированным результатом
		ParsingResult result = parsingService.parseAndPublishAll();

		// Then — сумма счётчиков равна шести, текущая ошибка отделена от не начатых позиций
		assertThat(result).isNotNull();
		assertThat(result).extracting(ParsingResult::getPublished, ParsingResult::getSkipped,
				ParsingResult::getFailed, ParsingResult::getNotProcessed)
				.containsExactly(1, 1, 2, 2);
		assertThat(result.getStopReason()).isEqualTo(ParsingResult.StopReason.KAFKA_FAILURE);
		verify(steamApiClient, never()).fetchAppDetails(400);
		verify(steamApiClient, never()).fetchAppDetails(500);
	}

	/**
	 * Проверяет однократную публикацию каждой позиции, включая повторяющиеся appId.
	 */
	@Test
	void shouldPublishEachPositionOnce_WhenAppIdsContainDuplicates() {
		// Given — один appId намеренно указан в двух самостоятельных позициях
		when(properties.getAppIds()).thenReturn(List.of(220, 570, 220));
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(freeApp(220, "Repeated game")));
		when(steamApiClient.fetchAppDetails(570)).thenReturn(Optional.of(freeApp(570, "Other game")));

		// When — последовательный обход всех позиций
		parsingService.parseAndPublishAll();

		// Then — нет ни повторного обхода успешных позиций, ни дедупликации исходного списка
		verify(steamApiClient, times(2)).fetchAppDetails(220);
		verify(steamApiClient).fetchAppDetails(570);
		ArgumentCaptor<ProductPriceMessage> messages = ArgumentCaptor.forClass(ProductPriceMessage.class);
		verify(rawPriceProducer, times(3)).publish(messages.capture());
		assertThat(messages.getAllValues()).extracting(ProductPriceMessage::getExternalId)
				.containsExactly("steam-220", "steam-570", "steam-220");
	}

	/**
	 * Проверяет учёт ошибки Steam API и сохранение её причины в журнале.
	 */
	@Test
	void shouldCountSteamApiFailureAndLogCause_WhenFetchingFails(CapturedOutput output) {
		// Given — ошибка клиента для первой игры
		SteamApiException failure = new SteamApiException("Ошибка Steam API для appId=220");
		when(properties.getAppIds()).thenReturn(List.of(220, 570));
		when(steamApiClient.fetchAppDetails(220)).thenThrow(failure);
		when(steamApiClient.fetchAppDetails(570)).thenReturn(Optional.empty());

		// When — локальная ошибка фиксируется, обход продолжается до следующего пропуска
		ParsingResult result = parsingService.parseAndPublishAll();

		// Then — исходная причина сохранена, недостоверная цена не публикуется
		assertThat(result).isEqualTo(new ParsingResult(0, 1, 1, 0, ParsingResult.StopReason.COMPLETED));
		assertThat(output.getAll()).contains(failure.getMessage(), SteamApiException.class.getName());
		verify(steamApiClient).fetchAppDetails(570);
		verify(rawPriceProducer, never()).publish(any());
	}

	/**
	 * Проверяет остановку при ошибке Kafka, сохранение причины и отсутствие следующего запроса.
	 */
	@Test
	void shouldReturnKafkaFailureAndStop_WhenPublishingFails(CapturedOutput output) {
		// Given — окончательная ошибка producer для первой игры
		PricePublishingException failure = new PricePublishingException(
				"Не удалось опубликовать цену: steam-220", new IllegalStateException("Kafka unavailable"));
		when(properties.getAppIds()).thenReturn(List.of(220, 570));
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(paidApp(220, "First game", 499)));
		doThrow(failure).when(rawPriceProducer).publish(any(ProductPriceMessage.class));

		// When — окончательная ошибка завершает обход управляемо
		ParsingResult result = parsingService.parseAndPublishAll();

		// Then — причина доступна в результате и журнале, обход остановлен
		assertThat(result).isEqualTo(new ParsingResult(0, 0, 1, 1, ParsingResult.StopReason.KAFKA_FAILURE));
		assertThat(output.getAll()).contains(failure.getMessage(), "Kafka unavailable", PricePublishingException.class.getName());
		verify(rawPriceProducer).publish(any(ProductPriceMessage.class));
		verify(steamApiClient, never()).fetchAppDetails(570);
	}

	/**
	 * Проверяет отсутствие публикации неполной цены и продолжение обработки следующей игры.
	 */
	@ParameterizedTest
	@CsvSource(delimiter = '|', value = {
			"missing | price_overview",
			"null | price_overview",
			"{} | final",
			"{\"currency\":\"USD\"} | final",
			"{\"final\":null} | final"
	})
	void shouldSkipIncompletePriceAndContinue_WhenPaidResponseIncomplete(String overview, String reason) throws Exception {
		// Given — синтетический ответ; ID в data намеренно отличается от запрошенного 220
		when(properties.getAppIds()).thenReturn(List.of(220, 570));
		when(properties.getRequestDelayMs()).thenReturn(0L);
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(incompletePaidApp(overview)));
		when(steamApiClient.fetchAppDetails(570)).thenReturn(Optional.of(freeApp(570, "Next game")));

		// When — обход неполного и следующего корректного наблюдения
		parsingService.parseAndPublishAll();

		// Then — опубликована только следующая игра
		ArgumentCaptor<ProductPriceMessage> message = ArgumentCaptor.forClass(ProductPriceMessage.class);
		verify(rawPriceProducer).publish(message.capture());
		assertThat(message.getValue().getExternalId()).isEqualTo("steam-570");
		assertThat(message.getValue().getPrice()).isEqualByComparingTo("0.00");
		verify(steamApiClient).fetchAppDetails(570);
	}

	/**
	 * Проверяет ошибку с запрошенным appId и конкретным отсутствующим полем цены.
	 */
	@ParameterizedTest
	@CsvSource(delimiter = '|', value = {
			"missing | price_overview",
			"null | price_overview",
			"{} | final",
			"{\"currency\":\"USD\"} | final",
			"{\"final\":null} | final"
	})
	void shouldLogRequestedAppIdAndReason_WhenPaidResponseIncomplete(
			String overview, String reason, CapturedOutput output) throws Exception {
		// Given — синтетический ответ с data.steam_appid=999 при запросе appId=220
		when(properties.getAppIds()).thenReturn(List.of(220));
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(incompletePaidApp(overview)));

		// When — обработка неполной цены
		parsingService.parseAndPublishAll();

		// Then — диагностическая строка содержит уровень ошибки, запрошенный ID и причину
		assertThat(output.getAll().lines().anyMatch(line ->
				line.contains("ERROR") && line.contains("appId=220") && line.contains(reason)))
				.as("Ошибка должна содержать запрошенный appId=220 и причину %s", reason).isTrue();
	}

	private static SteamAppData incompletePaidApp(String overview) throws Exception {
		String priceProperty = "missing".equals(overview) ? "" : ",\"price_overview\":" + overview;
		return new ObjectMapper().readValue(
				"{\"steam_appid\":999,\"is_free\":false" + priceProperty + "}", SteamAppData.class);
	}

	/**
	 * Проверяет публикацию цен для всех успешно полученных приложений.
	 */
	@Test
	void shouldPublishAllPrices_WhenSteamApiReturnsData() {
		// Given — подготовка данных и моков
		when(properties.getAppIds()).thenReturn(List.of(220, 570));
		when(properties.getCountryCode()).thenReturn("us");
		when(properties.getRequestDelayMs()).thenReturn(0L);
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.of(paidApp(220, "Half-Life 2", 499)));
		when(steamApiClient.fetchAppDetails(570)).thenReturn(Optional.of(freeApp(570, "Dota 2")));

		// When — выполнение тестируемого действия
		parsingService.parseAndPublishAll();

		// Then — проверка результатов
		verify(rawPriceProducer, times(2)).publish(any(ProductPriceMessage.class));
	}

	/**
	 * Проверяет пропуск приложения при отсутствии данных от Steam API.
	 */
	@Test
	void shouldSkipApp_WhenSteamApiReturnsEmpty() {
		// Given — подготовка данных и моков
		when(properties.getAppIds()).thenReturn(List.of(220));
		when(properties.getCountryCode()).thenReturn("us");
		when(steamApiClient.fetchAppDetails(220)).thenReturn(Optional.empty());

		// When — выполнение тестируемого действия
		parsingService.parseAndPublishAll();

		// Then — проверка результатов
		verify(rawPriceProducer, never()).publish(any());
	}

	private static SteamAppData paidApp(int appId, String name, int finalCents) {
		SteamPriceOverview overview = new SteamPriceOverview();
		overview.setFinalPrice(finalCents);
		overview.setCurrency("USD");

		SteamAppData appData = new SteamAppData();
		appData.setSteamAppId(appId);
		appData.setName(name);
		appData.setFree(false);
		appData.setPriceOverview(overview);
		return appData;
	}

	private static SteamAppData freeApp(int appId, String name) {
		SteamAppData appData = new SteamAppData();
		appData.setSteamAppId(appId);
		appData.setName(name);
		appData.setFree(true);
		return appData;
	}
}
