package io.github.solar.parser.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.client.SteamApiClient;
import io.github.solar.parser.config.ParserBeanConfig;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.kafka.RawPriceProducer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * Проверяет полный путь HTTP → production-клиент и оркестратор → production producer → Kafka broker.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"steam.parser.run-once=false",
		"steam.parser.schedule-cron=-",
		"steam.parser.app-ids=220,570,730",
		"steam.parser.country-code=us",
		"steam.parser.request-delay-ms=0",
		"spring.kafka.producer.properties.max.block.ms=5000",
		"spring.kafka.producer.properties.request.timeout.ms=2000",
		"spring.kafka.producer.properties.delivery.timeout.ms=5000"
})
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ExtendWith(OutputCaptureExtension.class)
@Execution(ExecutionMode.SAME_THREAD)
class SteamPriceParsingIntegrationTest {

	private static final String SCENARIO = "sequential-parsing";

	@Container
	static KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.0")
			.withLabel("price-tracker.test", "bug-03-parsing")
			.withStartupTimeout(Duration.ofSeconds(90));

	@RegisterExtension
	static WireMockExtension wireMock = WireMockExtension.newInstance()
			.options(wireMockConfig().dynamicPort()).build();

	@Autowired
	private SteamPriceParsingService service;

	@Autowired
	private SteamParserProperties properties;

	@Autowired
	private KafkaTemplate<String, ProductPriceMessage> kafkaTemplate;

	@Autowired
	private ObjectMapper objectMapper;

	@org.springframework.test.context.bean.override.mockito.MockitoSpyBean
	private io.github.solar.parser.kafka.RawPriceProducer rawPriceProducer;

	private String topic;

	/**
	 * Направляет production HTTP-клиент и Kafka producer в изолированные тестовые ресурсы.
	 */
	@DynamicPropertySource
	static void configureEndpoints(DynamicPropertyRegistry registry) {
		registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
		registry.add("steam.parser.api-base-url", () -> wireMock.baseUrl() + "/api/appdetails");
	}

	/**
	 * Проверяет, что producer сохранил serializer и type headers из production application.yaml.
	 */
	@BeforeEach
	void verifyProductionSerialization() {
		var configuration = kafkaTemplate.getProducerFactory().getConfigurationProperties();
		assertThat(configuration.get(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG)).isEqualTo(StringSerializer.class);
		assertThat(configuration.get(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG)).isEqualTo(JsonSerializer.class);
		assertThat(String.valueOf(configuration.get(JsonSerializer.ADD_TYPE_INFO_HEADERS))).isEqualTo("true");
	}

	/**
	 * Удаляет созданный топик даже при падении проверки; контекст и контейнер закрываются расширениями JUnit.
	 */
	@AfterEach
	void deleteTestTopic() throws Exception {
		if (topic != null) {
			Admin admin = admin();
			try {
				admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
			} finally {
				admin.close(Duration.ofSeconds(5));
			}
		}
	}

	/**
	 * Проверяет продолжение после HTTP 503 в середине списка и ровно две подтверждённые публикации.
	 */
	@Test
	@Timeout(45)
	void shouldPublishOtherGamesOnce_WhenMiddleSteamRequestFails() throws Exception {
		// Given — WireMock разрешает корректные ответы только в порядке 220 → 570 → 730
		createTopic(Map.of());
		stubGame(220, "Game 220", 499, Scenario.STARTED, "first-done");
		for (int attempt = 0; attempt < 3; attempt++) {
			String state = attempt == 0 ? "first-done" : "retry-" + attempt;
			String nextState = attempt == 2 ? "second-done" : "retry-" + (attempt + 1);
			wireMock.stubFor(get(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("570"))
					.inScenario(SCENARIO).whenScenarioStateIs(state).willSetStateTo(nextState)
					.willReturn(aResponse().withStatus(503).withBody("Steam temporarily unavailable")));
		}
		stubGame(730, "Game 730", 1299, "second-done", "done");

		// When — вызывается точка входа одного обхода с реальными HTTP и Kafka, без моков компонентов
		ParsingResult result = service.parseAndPublishAll();

		// Then — исчерпание HTTP retry локально, счётчики точны, повторных записей Kafka нет
		assertThat(result).isEqualTo(new ParsingResult(2, 0, 1, 0, ParsingResult.StopReason.COMPLETED));
		verifyRequests(1, 3, 1);
		var records = readAllRecords(2);
		assertThat(records).extracting(ConsumerRecord::key).containsExactly("steam-220:us", "steam-730:us");
		assertMessage(records.get(0), 220, "Game 220", "4.99");
		assertMessage(records.get(1), 730, "Game 730", "12.99");
	}

	/**
	 * Проверяет полный обход HTTP → Kafka после пустого ответа второй игры, включая HTTP 204 и пробелы.
	 */
	@ParameterizedTest(name = "HTTP {0}, body=[{1}]")
	@CsvSource({"204, ''", "200, ''", "200, '   '"})
	@Timeout(45)
	void shouldPublishNextGame_WhenMiddleHttpResponseIsEmptyOrWhitespace(int status, String body) throws Exception {
		// Given — корректная игра, пустой ответ и следующая корректная игра в заданном порядке
		createTopic(Map.of());
		stubGame(220, "Game 220", 499, Scenario.STARTED, "first-done");
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("570"))
				.inScenario(SCENARIO).whenScenarioStateIs("first-done").willSetStateTo("second-done")
				.willReturn(aResponse().withStatus(status).withHeader("Content-Type", "application/json").withBody(body)));
		stubGame(730, "Game 730", 1299, "second-done", "done");

		// When — реальные production-компоненты выполняют HTTP-запросы и публикацию в Kafka
		ParsingResult result = service.parseAndPublishAll();

		// Then — пустой ответ failed, обход завершён, каждая корректная позиция опубликована ровно один раз
		assertThat(result).isEqualTo(new ParsingResult(2, 0, 1, 0, ParsingResult.StopReason.COMPLETED));
		verifyRequests(1, 1, 1);
		var records = readAllRecords(2);
		assertThat(records).extracting(ConsumerRecord::key).containsExactly("steam-220:us", "steam-730:us");
		assertMessage(records.getFirst(), 220, "Game 220", "4.99");
		assertMessage(records.get(1), 730, "Game 730", "12.99");
	}

	/**
	 * Проверяет окончательный отказ реального broker из-за лимита топика без гонок с отключением Kafka.
	 */
	@Test
	@Timeout(45)
	void shouldStopBeforeNextHttpRequest_WhenBrokerRejectsOversizedMessage(CapturedOutput output) throws Exception {
		// Given — первая запись помещается в топик, вторая превышает broker-side max.message.bytes
		createTopic(Map.of("max.message.bytes", "1024"));
		stubGame(220, "Game 220", 499, Scenario.STARTED, "first-done");
		stubGame(570, "Oversized game " + "x".repeat(16_384), 999, "first-done", "second-done");
		stubGame(730, "Game 730", 1299, "second-done", "done");

		// When — настоящий producer получает от broker окончательную ошибку размера записи
		ParsingResult result = service.parseAndPublishAll();

		// Then — предыдущая запись сохранена, текущая failed, последняя позиция не начата
		assertThat(result).isEqualTo(new ParsingResult(1, 0, 1, 1, ParsingResult.StopReason.KAFKA_FAILURE));
		assertThat(output.getAll()).contains("RecordTooLargeException");
		verifyRequests(1, 1, 0);
		var records = readAllRecords(1);
		assertThat(records).extracting(ConsumerRecord::key).containsExactly("steam-220:us");
		assertMessage(records.getFirst(), 220, "Game 220", "4.99");
	}

	/** Проверяет единственную публикацию после HTTP retry и отсутствие повторов при Kafka failure. */
	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	@Timeout(45)
	void shouldPublishOnceAfterHttpRetry_WhenKafkaAcceptsOrRejects(boolean reject) throws Exception {
		// Given — вторая игра возвращает временную ошибку, затем данные
		createTopic(reject ? Map.of("max.message.bytes", "1024") : Map.of());
		stubGame(220, "Game 220", 499, Scenario.STARTED, "first-done");
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("570"))
				.inScenario(SCENARIO).whenScenarioStateIs("first-done").willSetStateTo("retry-done")
				.willReturn(aResponse().withStatus(503)));
		stubGame(570, reject ? "x".repeat(16384) : "Game 570", 999, "retry-done", "second-done");
		stubGame(730, "Game 730", 1299, "second-done", "done");
		// When — реальные HTTP и broker проходят через production-код
		var result = service.parseAndPublishAll();
		// Then — HTTP retry не повторяет публикации, отказ broker останавливает обход
		assertThat(result).isEqualTo(reject
				? new ParsingResult(1, 0, 1, 1, ParsingResult.StopReason.KAFKA_FAILURE)
				: new ParsingResult(3, 0, 0, 0, ParsingResult.StopReason.COMPLETED));
		verifyRequests(1, 2, reject ? 0 : 1);
		org.mockito.Mockito.verify(rawPriceProducer, org.mockito.Mockito.times(reject ? 2 : 3))
				.publish(org.mockito.ArgumentMatchers.any());
		assertThat(readAllRecords(reject ? 1 : 3)).extracting(ConsumerRecord::key)
				.containsExactlyElementsOf(reject ? List.of("steam-220:us") : List.of("steam-220:us", "steam-570:us", "steam-730:us"));
	}

	/** Проверяет точный частичный результат и сохранение Kafka-записи при блокирующем cooldown. */
	@Test
	@DirtiesContext
	@Timeout(45)
	void shouldKeepPublishedRecord_WhenRateLimitedStopsRun() throws Exception {
		// Given — серверная пауза превышает budget
		createTopic(Map.of());
		stubGame(220, "Game 220", 499, Scenario.STARTED, "first-done");
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("570"))
				.inScenario(SCENARIO).whenScenarioStateIs("first-done")
				.willReturn(aResponse().withStatus(429).withHeader("Retry-After", "60")));
		// When
		var result = service.parseAndPublishAll();
		// Then
		assertThat(result).isEqualTo(new ParsingResult(1, 0, 1, 1, ParsingResult.StopReason.RATE_LIMITED));
		verifyRequests(1, 1, 0);
		assertThat(readAllRecords(1)).extracting(ConsumerRecord::key).containsExactly("steam-220:us");
	}

	/** INV-01. После 503 и успешного HTTP-ответа один готовый UUID доходит до брокера без замены. */
	@Test
	@Timeout(45)
	void shouldPublishOneIdentifiedObservation_WhenSteamRetries503() throws Exception {
		// Given
		createTopic(Map.of());
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("220"))
				.inScenario(SCENARIO).whenScenarioStateIs(Scenario.STARTED).willSetStateTo("retry")
				.willReturn(aResponse().withStatus(503)));
		stubGame(220, "Game 220", 499, "retry", "done");
		var idsBeforePublish = new ArrayList<UUID>();
		doAnswer(call -> {
			idsBeforePublish.add(call.getArgument(0, ProductPriceMessage.class).getEventId());
			return call.callRealMethod();
		}).when(rawPriceProducer).publish(any());
		var parser = newParser(List.of(220), rawPriceProducer);

		// When
		var result = parser.parseAndPublishAll();

		// Then
		assertThat(result).isEqualTo(new ParsingResult(1, 0, 0, 0, ParsingResult.StopReason.COMPLETED));
		verifyRequests(2, 0, 0);
		var record = readAllRecords(1).getFirst();
		assertMessage(record, 220, "Game 220", "4.99");
		assertThat(record.key()).isEqualTo("steam-220:us");
		assertThat(idsBeforePublish).containsExactly(objectMapper.readValue(record.value(), ProductPriceMessage.class).getEventId());
	}

	/** INV-01. У платной игры нет валюты, поэтому наблюдение не передаётся даже в producer. */
	@Test
	@Timeout(45)
	void shouldSkipObservationPublication_WhenSteamPriceIsIncomplete() throws Exception {
		// Given
		createTopic(Map.of());
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("220"))
				.willReturn(aResponse().withStatus(200).withHeader("Content-Type", "application/json").withBody("""
						{"220":{"success":true,"data":{"steam_appid":220,"name":"Game 220",
						"is_free":false,"price_overview":{"final":499}}}}
						""")));
		var parser = newParser(List.of(220), rawPriceProducer);

		// When
		var result = parser.parseAndPublishAll();

		// Then
		assertThat(result).isEqualTo(new ParsingResult(0, 0, 1, 0, ParsingResult.StopReason.COMPLETED));
		verifyRequests(1, 0, 0);
		verifyNoInteractions(rawPriceProducer);
		assertThat(readAllRecords(0)).isEmpty();
	}

	/** INV-01, INV-03. Две позиции одной игры в одном обходе дают два независимых наблюдения. */
	@Test
	@Timeout(45)
	void shouldCreateDistinctObservations_WhenGameOccursTwiceInOneRun() throws Exception {
		// Given
		prepareIdenticalResponses();
		var parser = newParser(List.of(220, 220), rawPriceProducer);

		// When
		var result = parser.parseAndPublishAll();

		// Then
		assertThat(result).isEqualTo(new ParsingResult(2, 0, 0, 0, ParsingResult.StopReason.COMPLETED));
		assertIndependentObservations();
	}

	/** INV-03. Повтор обхода тем же экземпляром и новый экземпляр после рестарта заново опрашивают Steam. */
	@ParameterizedTest(name = "restart = {0}")
	@ValueSource(booleans = {false, true})
	@Timeout(45)
	void shouldCreateDistinctObservations_WhenParserRunsAgain(boolean restart) throws Exception {
		// Given
		prepareIdenticalResponses();
		var parser = newParser(List.of(220), rawPriceProducer);

		// When
		var first = parser.parseAndPublishAll();
		if (restart) {
			parser = newParser(List.of(220), new RawPriceProducer(kafkaTemplate, properties));
		}
		var second = parser.parseAndPublishAll();

		// Then
		assertThat(first).isEqualTo(new ParsingResult(1, 0, 0, 0, ParsingResult.StopReason.COMPLETED));
		assertThat(second).isEqualTo(first);
		assertIndependentObservations();
	}

	/** INV-02. Восстановление сохранённых байтов и повторный publish обходятся без нового опроса. */
	@Test
	@Timeout(45)
	void shouldRepublishSameObservation_WhenSavedMessageIsRestored() throws Exception {
		// Given
		createTopic(Map.of());
		stubGame(220, "Game 220", 499, Scenario.STARTED, "done");
		var parser = newParser(List.of(220), rawPriceProducer);
		assertThat(parser.parseAndPublishAll().getPublished()).isOne();
		var first = readAllRecords(1).getFirst();
		assertMessage(first, 220, "Game 220", "4.99");

		// When
		var restored = objectMapper.readValue(first.value(), ProductPriceMessage.class);
		rawPriceProducer.publish(restored);

		// Then
		verifyRequests(1, 0, 0);
		var records = readAllRecords(2);
		assertThat(records).extracting(ConsumerRecord::key).containsExactly("steam-220:us", "steam-220:us");
		var second = records.get(1);
		assertMessage(second, 220, "Game 220", "4.99");
		assertThat(objectMapper.readTree(second.value())).isEqualTo(objectMapper.readTree(first.value()));
	}

	/** Создаёт отдельный оркестратор, клиент и HTTP retry executor без изменения общих настроек Spring. */
	private SteamPriceParsingService newParser(List<Integer> ids, RawPriceProducer producer) {
		var settings = new SteamParserProperties();
		settings.setApiBaseUrl(wireMock.baseUrl() + "/api/appdetails");
		settings.setCountryCode(properties.getCountryCode());
		settings.setAppIds(ids);
		settings.setRequestDelayMs(0);
		var config = new ParserBeanConfig();
		var executor = config.steamHttpRetryExecutor(config.steamRestClient(settings), settings);
		return new SteamPriceParsingService(new SteamApiClient(executor, config.objectMapper(), settings), producer, settings);
	}

	/** Два отдельных HTTP-запроса возвращают одинаковые бизнес-поля. */
	private void prepareIdenticalResponses() throws Exception {
		createTopic(Map.of());
		stubGame(220, "Game 220", 499, Scenario.STARTED, "again");
		stubGame(220, "Game 220", 499, "again", "done");
	}

	/** Проверяет одинаковые ключи и бизнес-поля при различных UUID в фактических Kafka-записях. */
	private void assertIndependentObservations() throws Exception {
		verifyRequests(2, 0, 0);
		var records = readAllRecords(2);
		assertThat(records).extracting(ConsumerRecord::key).containsExactly("steam-220:us", "steam-220:us");
		var ids = new ArrayList<UUID>();
		for (var record : records) {
			assertMessage(record, 220, "Game 220", "4.99");
			ids.add(objectMapper.readValue(record.value(), ProductPriceMessage.class).getEventId());
		}
		assertThat(ids).doesNotContainNull().doesNotHaveDuplicates();
	}

	private Admin admin() {
		return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
				AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000, AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000));
	}

	private void createTopic(Map<String, String> config) throws Exception {
		String name = "bug-03-" + UUID.randomUUID();
		Admin admin = admin();
		try {
			admin.createTopics(List.of(new NewTopic(name, 1, (short) 1).configs(config)))
					.all().get(10, TimeUnit.SECONDS);
		} finally {
			admin.close(Duration.ofSeconds(5));
		}
		topic = name;
		properties.setKafkaTopic(topic);
	}

	private void stubGame(int appId, String title, int finalPrice, String state, String nextState) throws Exception {
		String body = objectMapper.writeValueAsString(Map.of(String.valueOf(appId), Map.of("success", true,
				"data", Map.of("steam_appid", appId, "name", title, "is_free", false,
						"price_overview", Map.of("currency", "USD", "final", finalPrice)))));
		wireMock.stubFor(get(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("" + appId))
				.withQueryParam("cc", equalTo("us")).withQueryParam("l", equalTo("russian"))
				.withHeader("User-Agent", equalTo("SteamPriceMonitor/1.0"))
				.inScenario(SCENARIO).whenScenarioStateIs(state).willSetStateTo(nextState)
				.willReturn(aResponse().withHeader("Content-Type", "application/json").withBody(body)));
	}

	private void verifyRequests(int first, int second, int third) {
		wireMock.verify(first, getRequestedFor(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("220")));
		wireMock.verify(second, getRequestedFor(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("570")));
		wireMock.verify(third, getRequestedFor(urlPathEqualTo("/api/appdetails")).withQueryParam("appids", equalTo("730")));
		assertThat(wireMock.getAllServeEvents()).hasSize(first + second + third);
	}

	private List<ConsumerRecord<String, byte[]>> readAllRecords(int expectedCount) {
		var configuration = Map.<String, Object>of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
				ConsumerConfig.GROUP_ID_CONFIG, "bug-03-reader-" + UUID.randomUUID(),
				ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false, ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
		var consumer = new KafkaConsumer<>(configuration, new StringDeserializer(), new ByteArrayDeserializer());
		try {
			var partition = new TopicPartition(topic, 0);
			consumer.assign(List.of(partition));
			consumer.seekToBeginning(List.of(partition));
			var records = new ArrayList<ConsumerRecord<String, byte[]>>();
			long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
			while (records.size() < expectedCount && System.nanoTime() < deadline) {
				consumer.poll(Duration.ofMillis(250)).forEach(records::add);
			}
			assertThat(records).hasSize(expectedCount);
			// Все send().get() завершены: high watermark проверяет и записи за пределами полученного batch.
			assertThat(consumer.endOffsets(List.of(partition), Duration.ofSeconds(5)))
					.containsEntry(partition, (long) expectedCount);
			return records;
		} finally {
			consumer.close(Duration.ofSeconds(5));
		}
	}

	private void assertMessage(ConsumerRecord<String, byte[]> record, int appId, String title, String price) throws Exception {
		assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
		assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
				.isEqualTo(ProductPriceMessage.class.getName());
		var eventId = UUID.fromString(objectMapper.readTree(record.value()).required("eventId").asText());
		assertThat(objectMapper.readValue(record.value(), ProductPriceMessage.class))
				.isEqualTo(ProductPriceMessage.builder().externalId("steam-" + appId).title(title).price(new BigDecimal(price))
						.url("https://store.steampowered.com/app/" + appId).schemaVersion(3).eventId(eventId)
						.countryCode(properties.getCountryCode()).currency("USD").isFree(false).build());
	}
}
