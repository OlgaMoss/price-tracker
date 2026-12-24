package io.github.solar.analytics.migration;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.SQLException;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Контракт V3 на настоящем PostgreSQL. Каждая проверка получает собственную схему. */
@Testcontainers
class ProcessedPriceMessagesMigrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    private static final String TABLE = "processed_price_messages";
    private static final UUID EVENT = UUID.fromString("00000000-0000-4000-8000-000000000001");
    private static final byte[] DIGEST = new byte[32];
    private PostgresMigrationTestSupport db;

    /** Изолирует DDL и данные от остальных тестов и рабочей БД. */
    @BeforeEach
    void setUp() {
        db = new PostgresMigrationTestSupport(postgres);
    }

    /** Проверяет именно upgrade V2 → V3 с данными, повторный migrate и отсутствие фиктивных маркеров. */
    @Test
    void shouldPreserveExistingOffersAndHistory_WhenUpgradingTwice() {
        // Given
        Flyway.configure().dataSource(db.jdbc.getDataSource()).schemas(db.schema).defaultSchema(db.schema)
                .locations("classpath:db/migration").target("2").load().migrate();
        db.jdbc.update("""
                INSERT INTO products(external_id, title, current_price, updated_at, country_code,
                                     current_currency, current_is_free, currency_sequence)
                VALUES ('steam-220','Game',5.00,now(),'us','USD',false,2)
                """);
        db.jdbc.update("""
                INSERT INTO price_history(product_id, price, checked_at, currency, is_free, currency_sequence)
                SELECT id, 100.00, now(), 'RUB', false, 1 FROM products
                UNION ALL SELECT id, 5.00, now(), 'USD', false, 2 FROM products
                """);
        var products = db.jdbc.queryForList("SELECT * FROM products");
        var history = db.jdbc.queryForList("SELECT * FROM price_history ORDER BY id");
        // When
        db.migrate();
        var migrations = db.jdbc.queryForList("SELECT * FROM flyway_schema_history ORDER BY installed_rank");
        db.migrate();
        // Then
        assertThat(db.jdbc.queryForList("SELECT * FROM products")).isEqualTo(products);
        assertThat(db.jdbc.queryForList("SELECT * FROM price_history ORDER BY id")).isEqualTo(history);
        assertThat(db.jdbc.queryForList("SELECT * FROM flyway_schema_history ORDER BY installed_rank")).isEqualTo(migrations);
        assertThat(migrations).extracting(row -> row.get("version")).containsExactly("1", "2", "3");
        requireTable();
        assertThat(db.jdbc.queryForList("SELECT * FROM processed_price_messages")).isEmpty();
    }

    /** INV-04, INV-11. Только полное совпадение идентичности нарушает физическую уникальность. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldRejectDuplicateIdentity_WhenOtherKeysShareFingerprint(boolean event) {
        // Given
        db.migrate();
        requireTable();
        insert(EVENT, null, null, null, DIGEST, 1);
        insert(UUID.randomUUID(), null, null, null, DIGEST, 1);
        insert(null, "raw", 0, 0L, DIGEST, 1);
        insert(null, "raw", 0, 1L, DIGEST, 1);
        insert(null, "raw", 1, 0L, DIGEST, 1);
        insert(null, "other", 0, 0L, DIGEST, 1);
        // When — другой отпечаток не должен расширять уникальный ключ.
        byte[] changed = DIGEST.clone();
        changed[0] = 1;
        // Then
        assertThatThrownBy(() -> {
            if (event) {
                insert(EVENT, null, null, null, changed, 1);
            } else {
                insert(null, "raw", 0, 0L, changed, 1);
            }
        }).isInstanceOf(DuplicateKeyException.class);
    }

    /** INV-04. Ни пустой ключ, ни часть координат, ни обе формы одновременно недопустимы. */
    @ParameterizedTest
    @CsvSource({
            "false,,,", "false,raw,,", "false,,0,", "false,,,1",
            "false,raw,0,", "false,raw,,1", "false,,0,1",
            "true,raw,0,1", "true,raw,,", "true,,0,", "true,,,1",
            "true,raw,0,", "true,raw,,1", "true,,0,1", "false,raw,-1,1", "false,raw,0,-1"
    })
    void shouldRejectInvalidIdentity_WhenInsertedDirectly(boolean event, String topic, Integer partition, Long offset) {
        // Given
        db.migrate();
        requireTable();
        // When
        UUID id = event ? EVENT : null;
        // Then
        assertThatThrownBy(() -> insert(id, topic, partition, offset, DIGEST, 1))
                .isInstanceOf(DataIntegrityViolationException.class)
                .rootCause().isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23514"));
    }

    /** INV-07. Оба поля отпечатка обязательны даже при прямой записи в PostgreSQL. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldRequireFingerprintAndVersion_WhenEitherIsNull(boolean missingDigest) {
        // Given
        db.migrate();
        requireTable();
        // When
        byte[] digest = missingDigest ? null : DIGEST;
        Integer version = missingDigest ? 1 : null;
        // Then
        assertThatThrownBy(() -> insert(EVENT, null, null, null, digest, version))
                .isInstanceOf(DataIntegrityViolationException.class)
                .rootCause().isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23502"));
    }

    /** Проверяет обе границы длины SHA-256 на уровне CHECK. */
    @ParameterizedTest
    @ValueSource(ints = {31, 33})
    void shouldRejectInvalidFingerprint_WhenLengthDiffersFrom32(int length) {
        // Given
        db.migrate();
        requireTable();
        // When
        byte[] digest = new byte[length];
        // Then
        assertThatThrownBy(() -> insert(EVENT, null, null, null, digest, 1))
                .isInstanceOf(DataIntegrityViolationException.class)
                .rootCause().isInstanceOfSatisfying(SQLException.class, error -> {
                    assertThat(error.getSQLState()).isEqualTo("23514");
                    assertThat(error.getMessage()).contains("ck_processed_price_messages_fingerprint");
                });
    }

    /** Явный NULL не допускается для времени обработки. */
    @Test
    void shouldRejectMarker_WhenProcessedAtIsNull() {
        // Given
        db.migrate();
        requireTable();
        // When
        String sql = """
                INSERT INTO processed_price_messages(event_id, fingerprint, fingerprint_version, processed_at)
                VALUES (?, ?, 1, NULL)
                """;
        // Then
        assertThatThrownBy(() -> db.jdbc.update(sql, EVENT, DIGEST))
                .isInstanceOf(DataIntegrityViolationException.class)
                .rootCause().isInstanceOfSatisfying(SQLException.class, error -> {
                    assertThat(error.getSQLState()).isEqualTo("23502");
                    assertThat(error.getMessage()).contains("processed_at");
                });
    }

    /** INV-15. Старый маркер переживает новую запись и повторный запуск миграций. */
    @Test
    void shouldRetainOldMarker_WhenNewRecordArrivesAndFlywayRunsAgain() {
        // Given
        db.migrate();
        requireTable();
        insert(EVENT, null, null, null, DIGEST, 1);
        // When
        insert(null, "raw", 0, 42L, DIGEST, 1);
        db.migrate();
        // Then
        assertThat(db.jdbc.queryForObject("""
                SELECT count(*) FROM processed_price_messages
                WHERE event_id=? AND fingerprint=? AND fingerprint_version=1 AND processed_at < now() - interval '20 years'
                """, Integer.class, EVENT, DIGEST)).isOne();
    }

    /** Отделяет отсутствие V3 от нарушений ограничений при существующей таблице. */
    private void requireTable() {
        assertThat(db.columns(TABLE)).as("Столбцы V3 processed_price_messages")
                .contains("event_id", "original_topic", "original_partition", "original_offset",
                        "fingerprint", "fingerprint_version", "processed_at");
    }

    /** Записывает старый маркер напрямую без участия JPA или будущего регистратора. */
    private void insert(UUID id, String topic, Integer partition, Long offset, byte[] digest, Integer version) {
        db.jdbc.update("""
                INSERT INTO processed_price_messages(event_id, original_topic, original_partition, original_offset,
                                                     fingerprint, fingerprint_version, processed_at)
                VALUES (?, ?, ?, ?, ?, ?, now() - interval '30 years')
                """, id, topic, partition, offset, digest, version);
    }
}
