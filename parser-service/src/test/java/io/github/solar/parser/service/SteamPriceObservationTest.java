package io.github.solar.parser.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.client.SteamApiClient;
import io.github.solar.parser.config.ParserBeanConfig;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.dto.SteamAppData;
import io.github.solar.parser.exception.IncompleteSteamPriceException;
import io.github.solar.parser.kafka.RawPriceProducer;
import io.github.solar.parser.mapper.SteamPriceMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/** RED-проверки Steam → mapper → producer с настоящим HTTP и изолированной Kafka. */
class SteamPriceObservationTest {

    @RegisterExtension
    static WireMockExtension wireMock = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort()).build();

    private final ObjectMapper json = new ObjectMapper();

    /** Проверяет смену страны между запросами и сохранение валюты ответа независимо от страны. */
    @Test
    @SuppressWarnings("unchecked")
    void shouldPublishRequestCountryAndSteamCurrency_WhenCountryChanges() {
        // Given — один и тот же USD-ответ выдаётся для ru и us намеренно.
        wireMock.stubFor(get(urlPathEqualTo("/api/appdetails"))
                .willReturn(okJson("{\"220\":{\"success\":true,\"data\":{\"steam_appid\":220,\"name\":\"Half-Life 2\","
                        + "\"is_free\":false,\"price_overview\":{\"final\":499,\"currency\":\"USD\"}}}}")));
        var properties = new SteamParserProperties();
        properties.setApiBaseUrl(wireMock.baseUrl() + "/api/appdetails");
        properties.setAppIds(List.of(220));
        var config = new ParserBeanConfig();
        var client = new SteamApiClient(config.steamHttpRetryExecutor(config.steamRestClient(properties), properties), json, properties);
        KafkaTemplate<String, ProductPriceMessage> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), any(ProductPriceMessage.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        var service = new SteamPriceParsingService(client, new RawPriceProducer(kafka, properties), properties);

        // When — настоящий клиент выполняет два обхода с разными cc.
        properties.setCountryCode("ru");
        var ru = service.parseAndPublishAll();
        properties.setCountryCode("us");
        var us = service.parseAndPublishAll();

        // Then — сначала подтверждаем HTTP, после чего сверяем контекст и ключ каждой публикации.
        wireMock.verify(1, getRequestedFor(urlPathEqualTo("/api/appdetails"))
                .withQueryParam("appids", equalTo("220")).withQueryParam("cc", equalTo("ru")));
        wireMock.verify(1, getRequestedFor(urlPathEqualTo("/api/appdetails"))
                .withQueryParam("appids", equalTo("220")).withQueryParam("cc", equalTo("us")));
        assertThat(ru.getPublished()).isEqualTo(1);
        assertThat(us.getPublished()).isEqualTo(1);
        var messages = ArgumentCaptor.forClass(ProductPriceMessage.class);
        var keys = ArgumentCaptor.forClass(String.class);
        verify(kafka, times(2)).send(eq("raw-prices"), keys.capture(), messages.capture());
        var first = json.valueToTree(messages.getAllValues().get(0));
        var second = json.valueToTree(messages.getAllValues().get(1));
        assertAll(
                () -> assertThat(first.path("countryCode").textValue()).isEqualTo("ru"),
                () -> assertThat(second.path("countryCode").textValue()).isEqualTo("us"),
                () -> assertThat(first.path("currency").textValue()).isEqualTo("USD"),
                () -> assertThat(second.path("currency").textValue()).isEqualTo("USD"),
                () -> assertThat(first.path("schemaVersion").intValue()).isEqualTo(3),
                () -> assertThat(keys.getAllValues()).containsExactly("steam-220:ru", "steam-220:us"));
    }

    /** Проверяет явную бесплатность без price_overview и допустимую неизвестную валюту. */
    @Test
    void shouldPreserveFreeAndNullCurrency_WhenFreeGameHasNoOverview() throws Exception {
        // Given
        var data = json.readValue("{\"steam_appid\":570,\"is_free\":true}", SteamAppData.class);
        // When
        var message = SteamPriceMapper.toProductPriceMessage(data).orElseThrow();
        var tree = json.valueToTree(message);
        // Then
        assertThat(message.getPrice()).isEqualByComparingTo("0.00");
        assertThat(tree.has("isFree")).isTrue();
        assertThat(tree.path("isFree").booleanValue()).isTrue();
        assertThat(tree.has("currency")).isTrue();
        assertThat(tree.path("currency").isNull()).isTrue();
    }

    /** Проверяет сохранение явной платности при денежном нуле. */
    @Test
    void shouldPreservePaidZeroAndCurrency_WhenSteamExplicitlySaysFalse() throws Exception {
        // Given
        var data = json.readValue("{\"steam_appid\":220,\"is_free\":false,\"price_overview\":{\"final\":0,\"currency\":\"USD\"}}", SteamAppData.class);
        // When
        var message = SteamPriceMapper.toProductPriceMessage(data).orElseThrow();
        var tree = json.valueToTree(message);
        // Then
        assertThat(message.getPrice()).isEqualByComparingTo("0.00");
        assertThat(tree.has("isFree")).isTrue();
        assertThat(tree.path("isFree").booleanValue()).isFalse();
        assertThat(tree.path("currency").textValue()).isEqualTo("USD");
    }

    /** Проверяет отказ отсутствующей и null бесплатности даже при полной денежной цене. */
    @ParameterizedTest
    @ValueSource(strings = {"", "\"is_free\":null,"})
    void shouldRejectIncompleteObservation_WhenFreeFlagIsUnknown(String free) throws Exception {
        // Given
        var data = json.readValue("{\"steam_appid\":220," + free + "\"price_overview\":{\"final\":499,\"currency\":\"USD\"}}", SteamAppData.class);
        // When
        Throwable failure = catchThrowable(() -> SteamPriceMapper.toProductPriceMessage(data));
        // Then
        assertThat(failure).isInstanceOf(IncompleteSteamPriceException.class).hasMessageContaining("is_free");
    }

    /** Проверяет отказ отсутствующей, null и пустой валюты платного ответа. */
    @ParameterizedTest
    @ValueSource(strings = {"", ",\"currency\":null", ",\"currency\":\"\"", ",\"currency\":\"   \""})
    void shouldRejectPaidObservation_WhenCurrencyIsMissingOrBlank(String currency) throws Exception {
        // Given
        var data = json.readValue("{\"steam_appid\":220,\"is_free\":false,\"price_overview\":{\"final\":499" + currency + "}}", SteamAppData.class);
        // When
        Throwable failure = catchThrowable(() -> SteamPriceMapper.toProductPriceMessage(data));
        // Then
        assertThat(failure).isInstanceOf(IncompleteSteamPriceException.class).hasMessageContaining("currency");
    }
}
