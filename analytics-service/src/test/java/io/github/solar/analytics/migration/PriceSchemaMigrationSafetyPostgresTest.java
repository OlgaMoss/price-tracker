package io.github.solar.analytics.migration;

import lombok.extern.slf4j.Slf4j;
import org.flywaydb.core.api.FlywayException;
import org.flywaydb.core.api.callback.Callback;
import org.flywaydb.core.api.callback.Context;
import org.flywaydb.core.api.callback.Event;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Проверяет production preflight callback и откат уже исполненной V2 в настоящей PostgreSQL-транзакции. */
@Slf4j
@Testcontainers(disabledWithoutDocker = true)
class PriceSchemaMigrationSafetyPostgresTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");
    private PostgresMigrationTestSupport db;

    /** Создаёт только изолированную legacy fixture с данными. */
    @BeforeEach
    void setUp() {
        db = new PostgresMigrationTestSupport(postgres);
        db.createSqlLegacy();
        db.seed();
    }

    /** Проверяет отказ production callback до записи baseline при изменённом типе или default. */
    @ParameterizedTest
    @ValueSource(strings = {
            "ALTER TABLE products ALTER COLUMN current_price TYPE numeric(11,2)",
            "ALTER TABLE products ALTER COLUMN title SET DEFAULT 'unexpected'"
    })
    void shouldRefuseBaselineMarker_WhenProductionPreflightFindsDrift(String drift) {
        // Given — намеренно обходим тестовый assertLegacyCatalog, проверяя настоящий callback.
        db.jdbc.execute(drift);
        var before = db.products();
        // When / Then
        assertThatThrownBy(() -> db.flyway().baseline()).hasStackTraceContaining("BUG-04 preflight");
        assertThat(db.products()).isEqualTo(before);
        if (Boolean.TRUE.equals(db.jdbc.queryForObject("SELECT to_regclass('flyway_schema_history') IS NOT NULL", Boolean.class))) {
            assertThat(db.jdbc.queryForObject("SELECT count(*) FROM flyway_schema_history WHERE type='BASELINE'", Integer.class)).isZero();
        }
    }

    /** Проверяет зависимости за пределами schema приложения: входящий FK и view. */
    @ParameterizedTest
    @ValueSource(strings = {"foreign_key", "view"})
    void shouldRefuseV2_WhenAnotherSchemaDependsOnLegacyTables(String dependency) {
        // Given
        db.baselineAfterFixturePreflight();
        String other = db.schema + "_external";
        db.jdbc.execute("CREATE SCHEMA " + other);
        if (dependency.equals("foreign_key")) {
            db.jdbc.execute("CREATE TABLE " + other + ".dependent(external_id varchar(255) REFERENCES products(external_id))");
            db.jdbc.update("INSERT INTO " + other + ".dependent VALUES ('steam-220')");
        } else {
            db.jdbc.execute("CREATE VIEW " + other + ".dependent AS SELECT external_id FROM products");
        }
        // When / Then
        assertThatThrownBy(db::migrate).hasStackTraceContaining("BUG-04 preflight");
        assertThat(db.jdbc.queryForList("SELECT external_id FROM " + other + ".dependent", String.class)).containsExactly("steam-220");
        assertThat(db.columns("products")).doesNotContain("country_code");
        assertThat(db.globalUniqueCount()).isEqualTo(1);
    }

    /** Проверяет границы timeout и rollback после всех DDL/backfill, до commit V2. */
    @Test
    void shouldRollbackCompletedV2_WhenFailureOccursInsideMigrationTransaction() {
        // Given
        db.baselineAfterFixturePreflight();
        var products = db.products();
        var history = db.history();
        var productSequence = db.sequence("products");
        var historySequence = db.sequence("price_history");
        var keys = db.keys();
        Map<String, Long> timeouts = new LinkedHashMap<>();
        Callback failureAfterV2 = afterV2(context -> {
            try (var statement = context.getConnection().createStatement()) {
                assertThat(context.getConnection().getAutoCommit()).isFalse();
                try (var rows = statement.executeQuery("SELECT name,setting::bigint FROM pg_settings WHERE name IN ('lock_timeout','statement_timeout') ORDER BY name")) {
                    while (rows.next()) {
                        timeouts.put(rows.getString(1), rows.getLong(2));
                    }
                }
                // На этой же connection видны уже завершённые, но ещё не committed изменения V2.
                try (var rows = statement.executeQuery("SELECT count(*) FROM pg_constraint WHERE conrelid='products'::regclass AND contype='u' AND cardinality(conkey)=2")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isEqualTo(1);
                }
                log.info("V2 transaction: autoCommit=false, timeoutsMs={}", timeouts);
                statement.execute("SELECT 1/0");
            } catch (SQLException error) {
                throw new FlywayException("forced failure after V2 DDL and backfill", error);
            }
        });
        // When
        assertThatThrownBy(() -> db.flyway(failureAfterV2).migrate()).hasStackTraceContaining("forced failure after V2");
        // Then — откатываются и SQL schema changes, и данные, и запись history версии 2.
        assertThat(timeouts).isEqualTo(Map.of("lock_timeout", 5000L, "statement_timeout", 60000L));
        assertThat(db.columns("products")).doesNotContain("country_code");
        assertThat(db.columns("price_history")).doesNotContain("currency");
        assertThat(db.products()).isEqualTo(products);
        assertThat(db.history()).isEqualTo(history);
        assertThat(db.keys()).isEqualTo(keys);
        assertThat(db.sequence("products")).isEqualTo(productSequence);
        assertThat(db.sequence("price_history")).isEqualTo(historySequence);
        assertThat(db.globalUniqueCount()).isEqualTo(1);
        assertThat(db.jdbc.queryForObject("SELECT count(*) FROM flyway_schema_history WHERE version='2'", Integer.class)).isZero();
    }

    private static Callback afterV2(Consumer<Context> action) {
        return new Callback() {
            @Override
            public boolean supports(Event event, Context context) {
                return event == Event.AFTER_EACH_MIGRATE && context.getMigrationInfo() != null
                        && "2".equals(context.getMigrationInfo().getVersion().getVersion());
            }

            @Override
            public boolean canHandleInTransaction(Event event, Context context) {
                return true;
            }

            @Override
            public void handle(Event event, Context context) {
                action.accept(context);
            }

            @Override
            public String getCallbackName() {
                return "assert-v2-transaction";
            }
        };
    }
}
