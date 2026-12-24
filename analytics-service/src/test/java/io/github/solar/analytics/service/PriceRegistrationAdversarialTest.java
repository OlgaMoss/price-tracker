package io.github.solar.analytics.service;

import com.zaxxer.hikari.HikariDataSource;
import io.github.solar.analytics.repository.ProductRepository;
import io.github.solar.common.dto.ProductPriceMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.verify;

/** Проверяет границы дедупликации на конкурирующих транзакциях и ограниченном пуле. */
@SpringBootTest(properties = {"spring.datasource.hikari.maximum-pool-size=3",
        "spring.datasource.hikari.connection-timeout=5000",
        "spring.datasource.hikari.connection-init-sql=SET statement_timeout = '15s'"})
@ActiveProfiles("test")
@Testcontainers
@Timeout(55)
class PriceRegistrationAdversarialTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired private PriceAnalysisService service;
    @Autowired private AutowireCapableBeanFactory beans;
    @Autowired private PlatformTransactionManager manager;
    @Autowired private HikariDataSource pool;
    @Autowired private JdbcTemplate jdbc;
    @MockitoSpyBean private ProductRepository products;
    private JdbcTemplate observer;

    /** Наблюдение за блокировками не занимает соединение из атакуемого пула. */
    @BeforeEach
    void prepare() {
        observer = new JdbcTemplate(new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
        observer.setQueryTimeout(4);
        jdbc.execute("TRUNCATE processed_price_messages, price_history, products");
    }

    /** Два разных UUID создают одно предложение. Ошибка второго INSERT оставляет возможность доставки заново. */
    @Test
    void shouldExposeUniqueFailureAndAllowRedelivery_WhenBothEventsCreateProduct() throws Exception {
        // Given
        var a = event(1, 100, "RUB");
        var b = event(2, 80, "RUB");
        // When
        var failure = overlap(a, b, TransactionDefinition.ISOLATION_READ_COMMITTED, "insert into products");
        // Then — до явной повторной доставки обработан только A.
        assertThat(failure).hasStackTraceContaining("uq_products_external_id_country_code").rootCause()
                .isInstanceOfSatisfying(SQLException.class, ex -> assertThat(ex.getSQLState()).isEqualTo("23505"));
        assertApplied(a);
        deliver(b);
        assertApplied(a, b);
        assertStableReplay(a, b);
    }

    /** Каждому изменившему цену наблюдению соответствует ровно одна запись в его транзакции. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldKeepBothObservations_WhenExistingOfferIsUpdatedConcurrently(boolean switchCurrency) throws Exception {
        // Given
        var base = event(1, 100, "RUB");
        deliver(base);
        var a = event(2, 80, switchCurrency ? "USD" : "RUB");
        var b = event(3, 70, switchCurrency ? "EUR" : "RUB");
        // When
        var failure = overlap(a, b, TransactionDefinition.ISOLATION_READ_COMMITTED, "update products");
        // Then — порядок разных UUID не задан. Фиксируем фактические последовательности для ревью FEAT-04.
        assertThat(failure).isNull();
        assertApplied(base, a, b);
        var sequences = jdbc.queryForList("SELECT currency, currency_sequence FROM price_history ORDER BY id");
        LoggerFactory.getLogger(getClass()).info("Параллельные переходы валют: {}", sequences);
        if (switchCurrency) {
            // Обе транзакции читали RUB/1. Проверяем каждый переход относительно прочитанного состояния.
            // Сквозную уникальность номера для разных валют этот контракт FEAT-03 не гарантирует.
            assertThat(sequences).extracting(row -> row.get("currency_sequence"))
                    .containsExactlyInAnyOrder(1L, 2L, 2L);
        } else {
            assertThat(sequences).extracting(row -> row.get("currency_sequence")).containsOnly(1L);
        }
        assertThat(jdbc.queryForObject("SELECT current_price::int FROM products", Integer.class)).isIn(70, 80);
        assertStableReplay(a, b);
    }

    /** Снимок конкурента фиксируется до commit владельца, уровень меняется только у второго участника. */
    @ParameterizedTest
    @ValueSource(strings = {"read committed", "repeatable read", "serializable"})
    void shouldDistinguishSerializationFailureFromDuplicate_WhenSnapshotPredatesCommit(String isolation) throws Exception {
        // Given
        int level = switch (isolation) {
            case "read committed" -> TransactionDefinition.ISOLATION_READ_COMMITTED;
            case "repeatable read" -> TransactionDefinition.ISOLATION_REPEATABLE_READ;
            default -> TransactionDefinition.ISOLATION_SERIALIZABLE;
        };
        var first = event(1, 100, "RUB");
        // When
        var failure = overlap(first, event(1, 100, "RUB"), level, "insert into processed_price_messages");
        // Then
        if (level == TransactionDefinition.ISOLATION_READ_COMMITTED) {
            assertThat(failure).isNull();
        } else {
            assertThat(failure).isNotNull().rootCause()
                    .isInstanceOfSatisfying(SQLException.class, ex -> assertThat(ex.getSQLState()).isEqualTo("40001"));
        }
        assertApplied(first);
        var next = new TransactionTemplate(manager);
        next.setIsolationLevel(level);
        next.executeWithoutResult(status -> deliver(first));
        assertApplied(first);
    }

    /** Три сервиса, 12 потоков, 48 повторов. Два соединения ждут INSERT, остальные потоки ждут пул. */
    @Test
    void shouldDrainAllDuplicates_WhenPoolIsSmallerThanWorkerCount() throws Exception {
        // Given
        var instances = IntStream.range(0, 3).mapToObj(i -> beans.createBean(PriceAnalysisService.class)).toList();
        assertThat(instances).doesNotHaveDuplicates();
        var start = new CountDownLatch(1);
        var message = event(1, 100, "RUB");
        try (var workers = Executors.newFixedThreadPool(12)) {
            var replies = IntStream.range(0, 48).mapToObj(i -> workers.submit(() -> {
                assertThat(start.await(12, TimeUnit.SECONDS)).isTrue();
                return instances.get(i % 3).analyzePrice(event(1, 100, "RUB"), "raw", 1, (long) i);
            })).toList();
            // When
            new TransactionTemplate(manager).executeWithoutResult(status -> {
                int owner = pid();
                deliver(message);
                start.countDown();
                await().atMost(Duration.ofSeconds(4)).until(() ->
                        pool.getHikariPoolMXBean().getThreadsAwaitingConnection() > 0
                                && observer.queryForObject("""
                                SELECT count(*) FROM pg_stat_activity WHERE ? = ANY(pg_blocking_pids(pid))
                                AND query ILIKE '%INSERT INTO processed_price_messages%'
                                """, Integer.class, owner) == 2);
            });
            // Then — ни одно исключение Future не поглощается.
            for (var reply : replies) {
                assertThat(reply.get(10, TimeUnit.SECONDS)).isEqualTo(new ObservationIdentity.Event(message.getEventId()));
            }
        }
        verify(products).findByExternalIdAndCountryCode("220", "ru");
        assertApplied(message);
        assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isZero();
    }

    /** Даже для известного UUID отсутствие соединения не считается успешным дублем. */
    @Test
    void shouldPropagateAcquisitionTimeout_WhenNoConnectionIsAvailable() throws Exception {
        // Given
        var a = event(1, 100, "RUB");
        deliver(a);
        try (var one = pool.getConnection(); var two = pool.getConnection(); var three = pool.getConnection()) {
            assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isEqualTo(3);
            // When / Then
            assertThatThrownBy(() -> deliver(a)).isInstanceOf(CannotCreateTransactionException.class)
                    .hasRootCauseInstanceOf(SQLTransientConnectionException.class);
        }
        deliver(a);
        assertApplied(a);
    }

    /** Владелец удерживает незавершённую запись до подтверждения PostgreSQL об ожидании конкретного SQL. */
    private Throwable overlap(ProductPriceMessage first, ProductPriceMessage second, int level, String statement)
            throws Exception {
        var waiter = new CompletableFuture<Integer>();
        var start = new CountDownLatch(1);
        var tx = new TransactionTemplate(manager);
        tx.setIsolationLevel(level);
        try (var worker = Executors.newSingleThreadExecutor()) {
            var result = worker.submit(() -> {
                assertThat(start.await(12, TimeUnit.SECONDS)).isTrue();
                return catchThrowable(() -> tx.executeWithoutResult(status -> {
                    assertThat(jdbc.queryForObject("SHOW transaction_isolation", String.class))
                            .isEqualTo(switch (level) {
                                case TransactionDefinition.ISOLATION_REPEATABLE_READ -> "repeatable read";
                                case TransactionDefinition.ISOLATION_SERIALIZABLE -> "serializable";
                                default -> "read committed";
                            });
                    waiter.complete(pid());
                    deliver(second);
                }));
            });
            new TransactionTemplate(manager).executeWithoutResult(status -> {
                int owner = pid();
                deliver(first);
                products.flush();
                start.countDown();
                int other = waiter.orTimeout(8, TimeUnit.SECONDS).join();
                await().atMost(Duration.ofSeconds(8)).until(() -> observer.queryForObject("""
                        SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=? AND ?=ANY(pg_blocking_pids(pid))
                            AND wait_event_type='Lock' AND regexp_replace(query, '\\s+', ' ', 'g') ILIKE ?)
                        """, Boolean.class, other, owner, "%" + statement + "%"));
            });
            return result.get(18, TimeUnit.SECONDS);
        }
    }

    /** PostgreSQL присваивает свой PID каждой активной сессии. */
    private int pid() {
        return jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class);
    }

    /** В этом тесте одно наблюдение всегда обрабатывается в отдельной транзакции. */
    private void assertApplied(ProductPriceMessage... events) {
        assertThat(jdbc.queryForList("SELECT event_id FROM processed_price_messages", UUID.class))
                .containsExactlyInAnyOrderElementsOf(List.of(events).stream().map(ProductPriceMessage::getEventId).toList());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM price_history", Integer.class)).isEqualTo(events.length);
        for (var event : events) {
            assertThat(jdbc.queryForList("""
                    SELECT h.price::int FROM price_history h JOIN processed_price_messages m ON h.xmin=m.xmin
                    WHERE m.event_id=? AND h.currency=?
                    """, Integer.class, event.getEventId(), event.getCurrency())).containsExactly(event.getPrice().intValueExact());
        }
    }

    /** Повтор обоих UUID не должен менять даже версии строк. */
    private void assertStableReplay(ProductPriceMessage a, ProductPriceMessage b) {
        var before = snapshot();
        deliver(a);
        deliver(b);
        assertThat(snapshot()).isEqualTo(before);
    }

    /** Снимок отражает физические изменения каждого из трёх типов записей. */
    private List<?> snapshot() {
        return List.of(jdbc.queryForList("SELECT xmin::text, * FROM products"),
                jdbc.queryForList("SELECT xmin::text, * FROM price_history ORDER BY id"),
                jdbc.queryForList("SELECT xmin::text, to_jsonb(m)::text FROM processed_price_messages m ORDER BY 2"));
    }

    /** Публичный вход для доставки. */
    private void deliver(ProductPriceMessage message) {
        service.analyzePrice(message, "raw", 1, 0L);
    }

    /** Все UUID принадлежат одной игре и стране. */
    private static ProductPriceMessage event(int id, int price, String currency) {
        return ProductPriceMessage.builder().externalId("220").title("Game").price(BigDecimal.valueOf(price))
                .schemaVersion(3).eventId(new UUID(0, id)).countryCode("ru").currency(currency).isFree(false).build();
    }
}
