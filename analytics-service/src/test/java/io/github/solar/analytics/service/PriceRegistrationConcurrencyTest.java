package io.github.solar.analytics.service;

import io.github.solar.analytics.exception.EventContentConflictException;
import io.github.solar.analytics.repository.ProductRepository;
import io.github.solar.analytics.validation.ProductPriceMessageValidator;
import io.github.solar.common.dto.ProductPriceMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** INV-11. PostgreSQL подтверждает ожидание чужой транзакции именно на INSERT маркера. */
@SpringBootTest
@ActiveProfiles("test")
@Testcontainers
@Timeout(60)
class PriceRegistrationConcurrencyTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired private PriceAnalysisService service;
    @Autowired private AutowireCapableBeanFactory beans;
    @Autowired private PlatformTransactionManager manager;
    @Autowired private JdbcTemplate jdbc;
    @MockitoSpyBean private ProductRepository products;
    private JdbcTemplate observer;

    /** Наблюдатель не участвует в транзакции вызывающего потока. */
    @BeforeEach
    void prepare() {
        observer = new JdbcTemplate(new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
        observer.setQueryTimeout(5);
        jdbc.execute("TRUNCATE processed_price_messages, price_history, products");
    }

    /** CON-01. Обе транзакции готовы до первого INSERT, победитель заранее неизвестен. */
    @Test
    void shouldApplyOnce_WhenBothWorkersStartTogether() throws Exception {
        // Given
        var gate = new CyclicBarrier(2);
        try (var workers = Executors.newFixedThreadPool(2)) {
            // When
            var a = workers.submit(() -> race(gate));
            var b = workers.submit(() -> race(gate));
            // Then
            assertThat(a.get(25, TimeUnit.SECONDS)).isNotEqualTo(b.get(25, TimeUnit.SECONDS));
            verify(products).findByExternalIdAndCountryCode("220", "ru");
            assertCommitted(event(1, 100), false);
        }
    }

    /** Оба участника используют собственное соединение и публичный API. */
    private int race(CyclicBarrier gate) {
        return new TransactionTemplate(manager).execute(status -> {
            int pid = session();
            try {
                gate.await(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new AssertionError(e);
            }
            service.analyzePrice(event(1, 100), "raw", 2, 17L);
            return pid;
        });
    }

    /** Варианты завершения первой транзакции и входа второго обработчика. */
    enum Scenario {
        CON_02_COMMIT, CON_03_ROLLBACK, CON_04_CONFLICT, CON_05_RECORD,
        CON_06_TWO_SERVICES, CON_07_UNCHANGED, CON_08_OTHER_UNIQUE
    }

    /** CON-02–08. Первый участник удерживает незавершённую запись до подтверждения блокировки второго. */
    @ParameterizedTest
    @EnumSource(Scenario.class)
    void shouldResolveAgainstCommittedState_WhenInsertWaitsForOwner(Scenario scenario) throws Exception {
        // Given
        boolean rollback = scenario == Scenario.CON_03_ROLLBACK;
        boolean unchanged = scenario == Scenario.CON_07_UNCHANGED;
        boolean unique = scenario == Scenario.CON_08_OTHER_UNIQUE;
        boolean conflict = scenario == Scenario.CON_04_CONFLICT;
        var first = scenario == Scenario.CON_05_RECORD ? legacy() : event(1, 100);
        var second = scenario == Scenario.CON_05_RECORD ? legacy() : event(unique ? 2 : 1, conflict ? 80 : 100);
        var other = service;
        if (scenario == Scenario.CON_06_TWO_SERVICES) {
            other = beans.createBean(PriceAnalysisService.class);
            assertThat(other).isNotSameAs(service);
        }
        if (unchanged) {
            service.analyzePrice(event(3, 100), "raw", 2, 16L);
            clearInvocations(products);
        }
        if (unique) {
            jdbc.execute("CREATE UNIQUE INDEX concurrent_digest ON processed_price_messages(fingerprint)");
        }
        var ready = new CompletableFuture<Integer>();
        var release = new CountDownLatch(1);
        var target = other;
        try (var worker = Executors.newSingleThreadExecutor()) {
            // When — второй поток стартует только после выполнения первого INSERT.
            var start = new CountDownLatch(1);
            var result = worker.submit(() -> {
                checkGate(start);
                return catchThrowable(() -> new TransactionTemplate(manager).executeWithoutResult(status -> {
                    ready.complete(session());
                    target.analyzePrice(second, "raw", 2, 17L);
                    if (!rollback && !unique && !conflict) {
                        // Пока сессия открыта, виден последний SQL, отправленный сервисом.
                        checkGate(release);
                    }
                }));
            });
            String ownerXid;
            try {
                ownerXid = new TransactionTemplate(manager).execute(status -> {
                    int owner = session();
                    service.analyzePrice(first, "raw", 2, 17L);
                    start.countDown();
                    int waiter = ready.orTimeout(10, TimeUnit.SECONDS).join();
                    assertThat(waiter).isNotEqualTo(owner);
                    await().atMost(Duration.ofSeconds(10)).until(() -> observer.queryForObject("""
                            SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = ?
                                AND ? = ANY(pg_blocking_pids(pid)) AND wait_event_type = 'Lock'
                                AND query ILIKE '%INSERT INTO processed_price_messages%ON CONFLICT%')
                            """, Boolean.class, waiter, owner));
                    assertThat(result.isDone()).isFalse();
                    assertThat(observer.queryForObject("SELECT count(*) FROM processed_price_messages", Integer.class))
                            .isEqualTo(unchanged ? 1 : 0);
                    if (rollback) {
                        status.setRollbackOnly();
                    }
                    return jdbc.queryForObject("SELECT pg_current_xact_id()::text", String.class);
                });
                // Then — после commit ожидающий обработчик отдельно запрашивает сохранённый отпечаток.
                if (!rollback && !conflict && !unique) {
                    await().atMost(Duration.ofSeconds(10)).until(() -> observer.queryForObject("""
                            SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = ? AND state = 'idle in transaction'
                                AND query ILIKE '%SELECT fingerprint_version, fingerprint FROM processed_price_messages%')
                            """, Boolean.class, ready.join()));
                }
            } finally {
                start.countDown();
                release.countDown();
            }
            var failure = result.get(20, TimeUnit.SECONDS);
            if (conflict) {
                assertThat(failure).isExactlyInstanceOf(EventContentConflictException.class);
            } else if (unique) {
                assertThat(failure).isInstanceOf(DuplicateKeyException.class).hasStackTraceContaining("concurrent_digest");
            } else {
                assertThat(failure).isNull();
            }
            verify(products, times(rollback ? 2 : 1)).findByExternalIdAndCountryCode("220", "ru");
            assertCommitted(first, unchanged);
            String markerXid = observer.queryForObject("""
                    SELECT xmin::text FROM processed_price_messages WHERE event_id IS DISTINCT FROM ?
                    """, String.class, new UUID(0, 3));
            if (rollback) {
                assertThat(markerXid).isNotEqualTo(ownerXid);
            } else {
                assertThat(markerXid).isEqualTo(ownerXid);
            }
        } finally {
            if (unique) {
                jdbc.execute("DROP INDEX concurrent_digest");
            }
        }
    }

    /** Ограничивает ожидание блокировок на стороне сервера и проверяет фактическую изоляцию. */
    private int session() {
        jdbc.execute("SET LOCAL statement_timeout = '18s'");
        jdbc.execute("SET LOCAL idle_in_transaction_session_timeout = '35s'");
        assertThat(jdbc.queryForObject("SHOW transaction_isolation", String.class)).isEqualTo("read committed");
        return jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class);
    }

    /** Останавливает тест при нарушении порядка синхронизации. */
    private static void checkGate(CountDownLatch gate) {
        try {
            assertThat(gate.await(20, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    /** Проверяет ключ, байты маркера, единственную цену и историю после завершения обоих участников. */
    private void assertCommitted(ProductPriceMessage message, boolean unchanged) {
        assertThat(observer.queryForObject("SELECT count(*) FROM processed_price_messages", Integer.class))
                .isEqualTo(unchanged ? 2 : 1);
        byte[] digest = PriceFingerprint.compute(1, message, ProductPriceMessageValidator.validate(message));
        var row = observer.queryForMap("""
                SELECT * FROM processed_price_messages WHERE event_id IS DISTINCT FROM ?
                """, new UUID(0, 3));
        assertThat((byte[]) row.get("fingerprint")).isEqualTo(digest);
        boolean record = message.getEventId() == null;
        assertThat(row).containsEntry("event_id", message.getEventId()).containsEntry("fingerprint_version", 1)
                .containsEntry("original_topic", record ? "raw" : null)
                .containsEntry("original_partition", record ? 2 : null)
                .containsEntry("original_offset", record ? 17L : null);
        assertThat(observer.queryForList("SELECT current_price::text FROM products", String.class)).containsExactly("100.00");
        assertThat(observer.queryForList("SELECT price::text FROM price_history", String.class)).containsExactly("100.00");
    }

    /** Готовит отдельный DTO каждой доставки. */
    private static ProductPriceMessage event(int id, int price) {
        return ProductPriceMessage.builder().externalId("220").title("Game").price(BigDecimal.valueOf(price))
                .schemaVersion(3).eventId(new UUID(0, id)).countryCode("ru").currency("RUB").isFree(false).build();
    }

    /** Старый формат без UUID. */
    private static ProductPriceMessage legacy() {
        return ProductPriceMessage.builder().externalId("220").title("Game").price(BigDecimal.valueOf(100)).build();
    }
}
