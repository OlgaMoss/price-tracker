package io.github.solar.analytics.service;

import io.github.solar.analytics.repository.ProductRepository;
import io.github.solar.common.dto.ProductPriceMessage;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.net.SocketFactory;
import java.io.FilterInputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/** Потеря соединения на границе COMMIT в реальном JDBC-драйвере и повтор через сервис. */
@SpringBootTest
@ActiveProfiles("test")
@Testcontainers
class PriceCommitRecoveryTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Autowired private PriceAnalysisService service;
    @Autowired private ProductRepository products;
    @Autowired private PlatformTransactionManager manager;
    @Autowired private JdbcTemplate jdbc;

    /** Простой протокол только в тесте позволяет проверить точные сообщения Query и CommandComplete. */
    @DynamicPropertySource
    static void connection(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", () -> postgres.getJdbcUrl()
                + (postgres.getJdbcUrl().contains("?") ? "&" : "?")
                + "sslmode=disable&preferQueryMode=simple&socketTimeout=15&socketFactory=" + CommitSocketFactory.class.getName());
        properties.add("spring.datasource.username", postgres::getUsername);
        properties.add("spring.datasource.password", postgres::getPassword);
    }

    /** При одной и той же ошибке соединения результат определяет только зафиксированное состояние БД. */
    @ParameterizedTest(name = "dropResponse={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void shouldRecoverByMarker_WhenCommitConnectionBreaks(boolean dropResponse) {
        // Given
        jdbc.execute("TRUNCATE processed_price_messages, price_history, products");
        var a = event(1, 100);
        var fault = new CommitFault();
        fault.dropResponse = dropResponse;
        // When — после flush разрываем реальное соединение до отправки команды или до чтения ответа драйвером.
        Throwable failure;
        try {
            failure = catchThrowable(() -> new TransactionTemplate(manager).executeWithoutResult(status -> {
                fault.pid = jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class);
                service.analyzePrice(a, "raw", 2, 17L);
                products.flush();
                assertThat(jdbc.queryForObject("SELECT count(*) FROM price_history", Integer.class)).isOne();
                CommitSocketFactory.armed.set(fault);
            }));
        } finally {
            CommitSocketFactory.armed.remove();
        }
        // Then — независимое подключение проверяет фактический результат до повторной доставки.
        assertThat(failure).hasStackTraceContaining("test connection cut at COMMIT");
        assertThat(fault.querySeen).isTrue();
        assertThat(fault.responseSeen).isEqualTo(dropResponse);
        await().atMost(Duration.ofSeconds(10)).until(() -> jdbc.queryForObject(
                "SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=?)", Boolean.class, fault.pid));
        int rows = dropResponse ? 1 : 0;
        assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_price_messages WHERE event_id=?",
                Integer.class, a.getEventId())).isEqualTo(rows);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM products", Integer.class)).isEqualTo(rows);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM price_history", Integer.class)).isEqualTo(rows);
        if (dropResponse) {
            service.analyzePrice(event(2, 80), "raw", 2, 18L);
        }
        var before = snapshot();
        service.analyzePrice(event(1, 100), "raw", 2, 17L);
        if (dropResponse) {
            assertThat(snapshot()).isEqualTo(before);
        }
        assertThat(jdbc.queryForList("SELECT current_price::text FROM products", String.class))
                .containsExactly(dropResponse ? "80.00" : "100.00");
        assertThat(jdbc.queryForList("SELECT price::text FROM price_history ORDER BY id", String.class))
                .containsExactlyElementsOf(dropResponse ? List.of("100.00", "80.00") : List.of("100.00"));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_price_messages WHERE event_id=?",
                Integer.class, a.getEventId())).isOne();
    }

    /** Снимок после применения более свежей цены. */
    private List<?> snapshot() {
        return List.of(jdbc.queryForList("SELECT xmin::text, * FROM products"),
                jdbc.queryForList("SELECT xmin::text, * FROM price_history ORDER BY id"),
                jdbc.queryForList("SELECT xmin::text, to_jsonb(m)::text FROM processed_price_messages m ORDER BY 2"));
    }

    /** Формирует повторяемое наблюдение с фиксированным UUID. */
    private static ProductPriceMessage event(int id, int price) {
        return ProductPriceMessage.builder().externalId("220").title("Game").price(BigDecimal.valueOf(price))
                .schemaVersion(3).eventId(new UUID(0, id)).countryCode("ru").currency("RUB").isFree(false).build();
    }

    /** Свидетельства инъекции в конкретной транзакции теста. */
    private static class CommitFault {
        int pid;
        boolean dropResponse;
        boolean querySeen;
        boolean responseSeen;
    }

    /** Только pgJDBC тестового контейнера создаёт этот сокет через createSocket без аргументов. */
    public static class CommitSocketFactory extends SocketFactory {
        private static final ThreadLocal<CommitFault> armed = new ThreadLocal<>();

        @Override
        public Socket createSocket() {
            return new Socket() {
                @Override
                public OutputStream getOutputStream() throws IOException {
                    return new FilterOutputStream(super.getOutputStream()) {
                        @Override
                        public void write(byte[] bytes, int off, int len) throws IOException {
                            var fault = armed.get();
                            if (fault != null && !fault.querySeen) {
                                assertThat(new String(bytes, off, len, StandardCharsets.US_ASCII))
                                        .isEqualTo("Q\0\0\0\013COMMIT\0");
                                fault.querySeen = true;
                                if (!fault.dropResponse) {
                                    cut();
                                }
                            }
                            out.write(bytes, off, len);
                        }
                    };
                }

                @Override
                public InputStream getInputStream() throws IOException {
                    return new FilterInputStream(super.getInputStream()) {
                        @Override
                        public int read(byte[] bytes, int off, int len) throws IOException {
                            var fault = armed.get();
                            if (fault != null && fault.querySeen && fault.dropResponse) {
                                // C + длина 11 + COMMIT с нулевым терминатором. Не передаём байты драйверу.
                                assertThat(new String(in.readNBytes(12), StandardCharsets.US_ASCII))
                                        .isEqualTo("C\0\0\0\013COMMIT\0");
                                fault.responseSeen = true;
                                cut();
                            }
                            return in.read(bytes, off, len);
                        }
                    };
                }

                private void cut() throws IOException {
                    armed.remove();
                    close();
                    throw new SocketException("test connection cut at COMMIT");
                }
            };
        }

        @Override public Socket createSocket(String host, int port) { throw new UnsupportedOperationException(); }
        @Override public Socket createSocket(String host, int port, InetAddress local, int n) { throw new UnsupportedOperationException(); }
        @Override public Socket createSocket(InetAddress host, int port) { throw new UnsupportedOperationException(); }
        @Override public Socket createSocket(InetAddress host, int port, InetAddress local, int n) { throw new UnsupportedOperationException(); }
    }
}
