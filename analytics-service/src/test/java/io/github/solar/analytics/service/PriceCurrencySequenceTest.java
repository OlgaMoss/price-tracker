package io.github.solar.analytics.service;

import io.github.solar.analytics.entity.PriceHistory;
import io.github.solar.analytics.entity.Product;
import io.github.solar.analytics.repository.PriceHistoryRepository;
import io.github.solar.analytics.repository.ProductRepository;
import io.github.solar.common.dto.ProductPriceMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.BeanWrapperImpl;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.Mockito.mock;

/** Проверяет последовательности валют и бесплатности настоящим сервисом с изолированными репозиториями. */
@ExtendWith(OutputCaptureExtension.class)
class PriceCurrencySequenceTest {

    private final State state = new State();

    /** Проверяет независимость двух предложений одной игры и раздельную историю. */
    @Test
    void shouldKeepOffersIndependent_WhenSameGameHasTwoCountries() {
        // Given
        state.accept(message("ru", "RUB", false, "100"));
        // When
        state.accept(message("us", "USD", false, "5"));
        state.accept(message("ru", "RUB", false, "80"));
        // Then
        assertThat(state.products).hasSize(2);
        assertThat(state.products).extracting("countryCode").containsExactly("ru", "us");
        assertThat(state.products).extracting(Product::getCurrentPrice)
                .usingComparatorForType(BigDecimal::compareTo, BigDecimal.class)
                .containsExactly(new BigDecimal("80"), new BigDecimal("5"));
        assertThat(state.history).extracting(h -> h.getProduct().getId()).containsExactly(1L, 2L, 1L);
    }

    /** Проверяет новое начало при возврате RUB и снижение только внутри каждой последовательности. */
    @Test
    void shouldStartThirdSequence_WhenCurrencyReturnsToRub(CapturedOutput output) {
        // Given
        state.accept(message("ru", "RUB", false, "100"));
        // When
        for (var message : List.of(message("ru", "RUB", false, "80"), message("ru", "USD", false, "5"),
                message("ru", "USD", false, "4"), message("ru", "RUB", false, "70"), message("ru", "RUB", false, "60"))) {
            state.accept(message);
        }
        // Then — обе проверки выполняются независимо, даже пока в JPA отсутствуют новые поля.
        assertAll(
                () -> assertThat(state.history).extracting("currency").containsExactly("RUB", "RUB", "USD", "USD", "RUB", "RUB"),
                () -> assertThat(state.history).extracting("currencySequence").containsExactly(1L, 1L, 2L, 2L, 3L, 3L),
                () -> assertThat(state.products.getFirst()).extracting("currencySequence", "currentCurrency")
                        .containsExactly(3L, "RUB"),
                () -> assertThat(dropCount(output)).isEqualTo(3));
    }

    /** Проверяет изменения суммы без переключения sequence и пропуск численно равного состояния. */
    @Test
    void shouldKeepSequence_WhenOnlyPriceChanges(CapturedOutput output) {
        // Given
        state.accept(message("ru", "RUB", false, "100"));
        // When
        state.accept(message("ru", "RUB", false, "80"));
        state.accept(message("ru", "RUB", false, "120"));
        state.accept(message("ru", "RUB", false, "120.000"));
        // Then
        assertThat(state.history).hasSize(3);
        assertThat(dropCount(output)).isEqualTo(1);
        assertThat(state.history).extracting("currencySequence").containsExactly(1L, 1L, 1L);
    }

    /** Проверяет запись истории и переключение валюты, даже если сумма численно равна. */
    @Test
    void shouldPersistCurrencyChange_WhenNumericPriceIsEqual(CapturedOutput output) {
        // Given
        state.accept(message("ru", "RUB", false, "5"));
        // When
        state.accept(message("ru", "USD", false, "5.00"));
        // Then
        assertThat(dropCount(output)).isZero();
        assertThat(state.history).hasSize(2);
        assertThat(state.products.getFirst()).extracting("currentCurrency", "currencySequence").containsExactly("USD", 2L);
    }

    /** Проверяет false→true, true→false и null→false, включая равные нулевые суммы. */
    @ParameterizedTest(name = "{0} → {1}")
    @MethodSource("freeTransitions")
    void shouldStartSequenceWithoutDrop_WhenFreeStatusChanges(Boolean before, Boolean after, String oldPrice,
                                                              String newPrice, CapturedOutput output) {
        // Given — неизвестность задаётся настоящим legacy, а не недопустимым v2 с null isFree.
        state.accept(before == null ? legacy(oldPrice) : message("ru", "RUB", before, oldPrice));
        // When
        state.accept(message("ru", "RUB", after, newPrice));
        // Then
        assertAll(
                () -> assertThat(dropCount(output)).isZero(),
                () -> assertThat(state.history).hasSize(2),
                () -> assertThat(state.products.getFirst()).extracting("currentIsFree", "currencySequence")
                        .containsExactly(after, 2L),
                () -> assertThat(state.history).extracting("isFree").containsExactly(before, after));
    }

    /** Проверяет неизвестную бесплатность legacy независимо от нулевой или положительной цены. */
    @ParameterizedTest
    @ValueSource(strings = {"0.00", "12.34"})
    void shouldPreserveUnknownFree_WhenLegacyIsAccepted(String price) {
        // Given
        var message = legacy(price);
        // When
        state.accept(message);
        // Then
        assertThat(state.products.getFirst()).extracting("countryCode", "currentCurrency", "currentIsFree", "currencySequence")
                .containsExactly("ru", "RUB", null, 1L);
        assertThat(state.history.getFirst()).extracting("currency", "isFree", "currencySequence")
                .containsExactly("RUB", null, 1L);
    }

    /** Проверяет snapshot валюты старых строк после последующих изменений текущей валюты. */
    @Test
    void shouldKeepHistoryCurrency_WhenCurrentCurrencyChangesAgain() {
        // Given
        state.accept(message("ru", "RUB", false, "100"));
        PriceHistory first = state.history.getFirst();
        // When
        state.accept(message("ru", "USD", false, "5"));
        PriceHistory second = state.history.getLast();
        state.accept(message("ru", "RUB", false, "70"));
        // Then
        assertAll(
                () -> assertThat(first).extracting("currency", "currencySequence").containsExactly("RUB", 1L),
                () -> assertThat(second).extracting("currency", "currencySequence").containsExactly("USD", 2L),
                () -> assertThat(state.products.getFirst()).extracting("currentCurrency").isEqualTo("RUB"));
    }

    /** Проверяет доступный сегодня эффект price drop — лог; публикация события пока не реализована. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("dropCases")
    void shouldRequireExplicitPaidAndSameCurrency_WhenClassifyingDrop(String scenario, ProductPriceMessage before,
                                                                     ProductPriceMessage after, long expected,
                                                                     CapturedOutput output) {
        // Given
        state.accept(before);
        // When
        state.accept(after);
        // Then
        assertThat(dropCount(output)).as(scenario).isEqualTo(expected);
    }

    private static Stream<Arguments> freeTransitions() {
        return Stream.of(Arguments.of(false, true, "5", "0"), Arguments.of(true, false, "0", "0"),
                Arguments.of(null, false, "12", "10"));
    }

    private static Stream<Arguments> dropCases() {
        return Stream.of(
                Arguments.of("явная платность, RUB", message("ru", "RUB", false, "100"), message("ru", "RUB", false, "80"), 1L),
                Arguments.of("другая валюта", message("ru", "RUB", false, "100"), message("ru", "USD", false, "5"), 0L),
                Arguments.of("бесплатность", message("ru", "RUB", false, "5"), message("ru", "RUB", true, "0"), 0L),
                Arguments.of("неизвестная предыдущая платность", legacy("100"), message("ru", "RUB", false, "80"), 0L),
                Arguments.of("неизвестная новая платность", message("ru", "RUB", false, "100"), legacy("80"), 0L),
                Arguments.of("два legacy", legacy("100"), legacy("80"), 0L),
                Arguments.of("платный ноль", message("ru", "RUB", false, "5"), message("ru", "RUB", false, "0"), 1L));
    }

    private static long dropCount(CapturedOutput output) {
        return output.getAll().lines().filter(line -> line.contains("Цена упала:")).count();
    }

    private static ProductPriceMessage message(String country, String currency, boolean free, String price) {
        return ProductPriceMessage.builder().externalId("steam-220").title("Half-Life 2").schemaVersion(2)
                .countryCode(country).currency(currency).isFree(free).price(new BigDecimal(price)).build();
    }

    private static ProductPriceMessage legacy(String price) {
        return ProductPriceMessage.builder().externalId("steam-220").title("Half-Life 2").price(new BigDecimal(price)).build();
    }

    /** Хранилище mock-репозиториев; принимает старый и будущий составной поиск без production-заглушек. */
    private static class State {
        final List<Product> products = new ArrayList<>();
        final List<PriceHistory> history = new ArrayList<>();
        final PriceAnalysisService service;

        State() {
            ProductRepository productRepository = mock(ProductRepository.class, call -> {
                if (call.getMethod().getName().startsWith("findByExternalId")) {
                    return products.stream().filter(p -> p.getExternalId().equals(call.getArgument(0)))
                            .filter(p -> call.getArguments().length == 1
                                    || call.getArgument(1).equals(new BeanWrapperImpl(p).getPropertyValue("countryCode")))
                            .findFirst();
                }
                if (call.getMethod().getName().equals("save")) {
                    Product product = call.getArgument(0);
                    if (product.getId() == null) {
                        product.setId((long) products.size() + 1);
                        products.add(product);
                    }
                    return product;
                }
                return org.mockito.Answers.RETURNS_DEFAULTS.answer(call);
            });
            PriceHistoryRepository historyRepository = mock(PriceHistoryRepository.class, call -> {
                if (call.getMethod().getName().equals("save")) {
                    history.add(call.getArgument(0));
                    return call.getArgument(0);
                }
                return org.mockito.Answers.RETURNS_DEFAULTS.answer(call);
            });
            service = new PriceAnalysisService(productRepository, historyRepository, mock(PriceObservationRegistry.class));
        }

        void accept(ProductPriceMessage message) {
            service.analyzePrice(message);
        }
    }
}
