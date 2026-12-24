package io.github.solar.analytics.migration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.SQLException;
import lombok.extern.slf4j.Slf4j;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Реальные V1/V2 и PostgreSQL catalog checks только в schema изолированного Testcontainer. */
@Slf4j
@Testcontainers(disabledWithoutDocker = true)
class PriceSchemaMigrationPostgresTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    private PostgresMigrationTestSupport db;

    /** Создаёт отдельную schema для каждого сценария, не используя настройки рабочей БД. */
    @BeforeEach
    void setUp() {
        db = new PostgresMigrationTestSupport(postgres);
    }

    /** Проверяет catalog metadata самой старой fixture независимо от отсутствующего Flyway. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldExposeBothPhysicalUniqueObjects_WhenLegacyFixtureIsCreated(boolean constraint) {
        // Given
        db.createSqlLegacy();
        db.jdbc.execute(constraint ? "ALTER TABLE products ADD CONSTRAINT extra_constraint_k4 UNIQUE(external_id)"
                : "CREATE UNIQUE INDEX extra_index_t8 ON products(external_id)");
        // When
        db.assertLegacyCatalog();
        // Then — pg_constraint не считает самостоятельный unique index constraint-объектом.
        assertThat(db.globalUniqueCount()).isEqualTo(2);
        assertThat(db.jdbc.queryForObject("SELECT count(*) FROM pg_constraint WHERE conrelid='products'::regclass AND contype='u'", Integer.class))
                .isEqualTo(constraint ? 2 : 1);
    }

    /** Проверяет пустую БД, версии 1/2, составной unique и CHECK обеих таблиц. */
    @Test
    void shouldCreateV1AndV2_WhenDatabaseIsEmpty() throws Exception {
        // Given
        assertThat(db.jdbc.queryForList("SELECT tablename FROM pg_tables WHERE schemaname=?", String.class, db.schema)).isEmpty();
        // When
        db.migrate();
        // Then
        assertThat(db.jdbc.queryForList("SELECT version FROM flyway_schema_history WHERE success ORDER BY installed_rank", String.class))
                .containsExactly("1", "2", "3");
        assertNewCatalog();
        assertOfferUniquenessAndChecks();
    }

    /** Проверяет baseline после catalog preflight и сохранность Hibernate-generated схемы и данных. */
    @Test
    void shouldPreserveDataAndGenerators_WhenHibernateSchemaIsBaselined() throws Exception {
        // Given — fixture сохраняет оба прежних JPA объявления уникальности.
        db.createHibernateLegacy();
        db.seed();
        var products = db.products();
        var history = db.history();
        var keys = db.keys();
        var productSequence = db.sequence("products");
        var historySequence = db.sequence("price_history");
        // When
        db.baselineAfterFixturePreflight();
        db.migrate();
        // Then
        assertThat(db.products()).isEqualTo(products);
        assertThat(db.history()).isEqualTo(history);
        assertThat(db.keys()).isEqualTo(keys);
        assertThat(db.sequence("products")).isEqualTo(productSequence);
        assertThat(db.sequence("price_history")).isEqualTo(historySequence);
        assertNewCatalog();
        assertBackfill();
        Long id = db.jdbc.queryForObject("""
                INSERT INTO products(external_id,title,current_price,updated_at,country_code,current_currency,current_is_free,currency_sequence)
                VALUES ('steam-next','Next',1.00,CURRENT_TIMESTAMP,'ru','RUB',false,1) RETURNING id
                """, Long.class);
        assertThat(id).isEqualTo(((Number) productSequence.get("last_value")).longValue() + 1);
        Long nextHistory = db.jdbc.queryForObject("""
                INSERT INTO price_history(product_id,price,checked_at,currency,is_free,currency_sequence)
                VALUES (?,1.00,CURRENT_TIMESTAMP,'RUB',false,1) RETURNING id
                """, Long.class, id);
        assertThat(nextHistory).isEqualTo(((Number) historySequence.get("last_value")).longValue() + 1);
    }

    /** Проверяет два физических объекта и произвольные имена: constraint+index либо два constraints. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldRemoveBothGlobalUniqueObjects_WhenNamesAreArbitrary(boolean secondIsConstraint) throws Exception {
        // Given
        db.createSqlLegacy();
        String name = "arbitrary_" + UUID.randomUUID().toString().replace("-", "");
        db.jdbc.execute(secondIsConstraint ? "ALTER TABLE products ADD CONSTRAINT " + name + " UNIQUE(external_id)"
                : "CREATE UNIQUE INDEX " + name + " ON products(external_id)");
        assertThat(db.globalUniqueCount()).isEqualTo(2);
        assertThat(db.jdbc.queryForObject("SELECT count(*) FROM pg_constraint WHERE conrelid='products'::regclass AND contype='u'", Integer.class))
                .isEqualTo(secondIsConstraint ? 2 : 1);
        db.seed();
        var products = db.products();
        var history = db.history();
        // When
        db.baselineAfterFixturePreflight();
        db.migrate();
        // Then
        assertThat(db.globalUniqueCount()).isZero();
        assertThat(db.products()).isEqualTo(products);
        assertThat(db.history()).isEqualTo(history);
        assertBackfill();
        assertNewCatalog();
        assertOfferUniquenessAndChecks();
    }

    /** Проверяет, что повторный migrate не повторяет backfill и не меняет history или sequences. */
    @Test
    void shouldLeaveDataAndFlywayHistoryUnchanged_WhenMigrateRunsAgain() throws Exception {
        // Given
        db.createSqlLegacy();
        db.seed();
        db.baselineAfterFixturePreflight();
        db.migrate();
        db.jdbc.update("UPDATE products SET country_code='us',current_currency='USD',current_is_free=false,currency_sequence=2");
        var products = db.jdbc.queryForList("SELECT * FROM products ORDER BY id");
        var history = db.jdbc.queryForList("SELECT * FROM price_history ORDER BY id");
        var migrations = db.jdbc.queryForList("SELECT * FROM flyway_schema_history ORDER BY installed_rank");
        var sequence = db.sequence("products");
        // When
        db.migrate();
        // Then
        assertThat(db.jdbc.queryForList("SELECT * FROM products ORDER BY id")).isEqualTo(products);
        assertThat(db.jdbc.queryForList("SELECT * FROM price_history ORDER BY id")).isEqualTo(history);
        assertThat(db.jdbc.queryForList("SELECT * FROM flyway_schema_history ORDER BY installed_rank")).isEqualTo(migrations);
        assertThat(db.sequence("products")).isEqualTo(sequence);
    }

    /** Проверяет отказ непустой неизвестной схеме без автоматического baseline. */
    @Test
    void shouldRefuseAutomaticBaseline_WhenSchemaIsUnknown() throws Exception {
        // Given
        db.jdbc.execute("CREATE TABLE unrelated(id integer PRIMARY KEY)");
        db.jdbc.update("INSERT INTO unrelated VALUES (7)");
        var flyway = db.flyway();
        // When / Then — наличие runtime проверено до assertThatThrownBy, ClassNotFound не маскирует требуемый отказ.
        assertThatThrownBy(flyway::migrate).hasMessageContaining("non-empty");
        assertThat(db.jdbc.queryForList("SELECT id FROM unrelated", Integer.class)).containsExactly(7);
        assertThat(db.jdbc.queryForObject("SELECT to_regclass('products') IS NULL", Boolean.class)).isTrue();
    }

    /** Проверяет fail-closed V2 при drift после принятого baseline и откат всех изменений V2. */
    @Test
    void shouldRefuseDriftWithoutPartialMigration_WhenPriceTypeDiffers() throws Exception {
        // Given
        db.createSqlLegacy();
        db.seed();
        db.baselineAfterFixturePreflight();
        db.jdbc.execute("ALTER TABLE products ALTER COLUMN current_price TYPE numeric(11,2)");
        var before = db.products();
        var flyway = db.flyway();
        // When / Then
        assertThatThrownBy(flyway::migrate).isInstanceOf(RuntimeException.class);
        assertThat(db.columns("products")).doesNotContain("country_code");
        assertThat(db.products()).isEqualTo(before);
        assertThat(db.globalUniqueCount()).isEqualTo(1);
        assertThat(db.jdbc.queryForObject("SELECT count(*) FROM flyway_schema_history WHERE version='2' AND success", Integer.class)).isZero();
    }

    /** Проверяет сохранение неизвестной входящей FK-зависимости без CASCADE. */
    @Test
    void shouldKeepUnknownDependency_WhenExternalIdHasIncomingForeignKey() throws Exception {
        // Given
        db.createSqlLegacy();
        db.seed();
        db.baselineAfterFixturePreflight();
        db.jdbc.execute("CREATE TABLE dependent_offer(external_id varchar(255) REFERENCES products(external_id))");
        db.jdbc.update("INSERT INTO dependent_offer VALUES ('steam-220')");
        var flyway = db.flyway();
        // When / Then
        assertThatThrownBy(flyway::migrate).isInstanceOf(RuntimeException.class);
        assertThat(db.jdbc.queryForList("SELECT external_id FROM dependent_offer", String.class)).containsExactly("steam-220");
        assertThat(db.jdbc.queryForObject("SELECT count(*) FROM pg_constraint WHERE conrelid='dependent_offer'::regclass AND contype='f'", Integer.class)).isEqualTo(1);
        assertThat(db.globalUniqueCount()).isEqualTo(1);
        assertThat(db.columns("products")).doesNotContain("country_code");
    }

    private void assertNewCatalog() {
        assertThat(db.columns("products")).contains("country_code", "current_currency", "current_is_free", "currency_sequence");
        assertThat(db.columns("price_history")).contains("currency", "is_free", "currency_sequence");
        assertThat(db.globalUniqueCount()).isZero();
        assertThat(db.columnTypes("products")).contains("country_code:character varying(2):true:",
                "current_currency:character varying(3):false:", "current_is_free:boolean:false:", "currency_sequence:bigint:true:");
        assertThat(db.columnTypes("price_history")).contains("currency:character varying(3):false:",
                "is_free:boolean:false:", "currency_sequence:bigint:true:");
        assertThat(db.jdbc.queryForObject("""
                SELECT count(*) FROM pg_constraint c WHERE c.conrelid='products'::regclass AND c.contype='u'
                AND ARRAY(SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY k(num,ord)
                          JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.num ORDER BY k.ord)
                    = ARRAY['external_id','country_code']
                """, Integer.class)).isEqualTo(1);
        assertThat(db.jdbc.queryForObject("""
                SELECT count(*) FROM pg_attribute WHERE attrelid='products'::regclass
                AND attname IN ('country_code','currency_sequence') AND attnotnull
                """, Integer.class)).isEqualTo(2);
        assertThat(db.jdbc.queryForObject("""
                SELECT count(*) FROM pg_attribute WHERE attrelid='products'::regclass
                AND attname IN ('current_currency','current_is_free') AND NOT attnotnull
                """, Integer.class)).isEqualTo(2);
        assertThat(db.jdbc.queryForObject("SELECT count(*) FROM pg_constraint WHERE conrelid='products'::regclass AND contype='c' AND convalidated", Integer.class)).isPositive();
        assertThat(db.jdbc.queryForObject("SELECT count(*) FROM pg_constraint WHERE conrelid='price_history'::regclass AND contype='c' AND convalidated", Integer.class)).isPositive();
        log.info("MIGRATED_CATALOG schema={}, globalUnique={}, constraints={}", db.schema, db.globalUniqueCount(),
                db.jdbc.queryForList("SELECT conrelid::regclass AS table_name,contype,pg_get_constraintdef(oid) AS definition FROM pg_constraint WHERE conrelid IN ('products'::regclass,'price_history'::regclass) ORDER BY conrelid,contype,conname"));
    }

    private void assertBackfill() {
        assertThat(db.jdbc.queryForList("SELECT country_code,current_currency,current_is_free,currency_sequence FROM products"))
                .allSatisfy(row -> assertThat(row).containsEntry("country_code", "ru").containsEntry("current_currency", "RUB")
                        .containsEntry("current_is_free", null).containsEntry("currency_sequence", 1L));
        assertThat(db.jdbc.queryForList("SELECT currency,is_free,currency_sequence FROM price_history"))
                .allSatisfy(row -> assertThat(row).containsEntry("currency", "RUB").containsEntry("is_free", null).containsEntry("currency_sequence", 1L));
    }

    private void assertOfferUniquenessAndChecks() {
        String insert = "INSERT INTO products(external_id,title,current_price,updated_at,country_code,current_currency,current_is_free,currency_sequence) VALUES (?,?,?,CURRENT_TIMESTAMP,?,?,?,?) RETURNING id";
        String id = "steam-check-" + UUID.randomUUID();
        Long product = db.jdbc.queryForObject(insert, Long.class, id, "Game", 0, "ru", null, true, 1);
        db.jdbc.queryForObject(insert, Long.class, id, "Game", 1, "us", "USD", false, 1);
        assertSqlState(() -> db.jdbc.queryForObject(insert, Long.class, id, "Game", 1, "ru", "RUB", false, 1), "23505");
        assertSqlState(() -> db.jdbc.queryForObject(insert, Long.class, "paid-null", "Game", 1, "ru", null, false, 1), "23514");
        assertSqlState(() -> db.jdbc.queryForObject(insert, Long.class, "free-nonzero", "Game", 1, "ru", "RUB", true, 1), "23514");
        db.jdbc.queryForObject(insert, Long.class, "unknown-free", "Game", 1, "ru", "RUB", null, 1);
        assertSqlState(() -> db.jdbc.queryForObject(insert, Long.class, "bad-country", "Game", 1, "RU", "RUB", false, 1), "23514");
        assertSqlState(() -> db.jdbc.queryForObject(insert, Long.class, "bad-currency", "Game", 1, "ru", "rub", false, 1), "23514");
        assertSqlState(() -> db.jdbc.queryForObject(insert, Long.class, "zero-sequence", "Game", 1, "ru", "RUB", false, 0), "23514");
        String history = "INSERT INTO price_history(product_id,price,checked_at,currency,is_free,currency_sequence) VALUES (?,?,CURRENT_TIMESTAMP,?,?,?)";
        db.jdbc.update(history, product, 0, null, true, 1);
        db.jdbc.update(history, product, 1, "RUB", null, 1);
        assertSqlState(() -> db.jdbc.update(history, product, 1, "rub", false, 1), "23514");
        assertSqlState(() -> db.jdbc.update(history, product, 1, null, false, 1), "23514");
        assertSqlState(() -> db.jdbc.update(history, product, 1, "RUB", true, 1), "23514");
        assertSqlState(() -> db.jdbc.update(history, product, 1, "RUB", false, 0), "23514");
        assertSqlState(() -> db.jdbc.update(history, Long.MAX_VALUE, 1, "RUB", false, 1), "23503");
    }

    private static void assertSqlState(Runnable action, String expected) {
        assertThatThrownBy(action::run).satisfies(error -> {
            Throwable cause = error;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            assertThat(cause).isInstanceOfSatisfying(SQLException.class, sql -> assertThat(sql.getSQLState()).isEqualTo(expected));
        });
    }

}
