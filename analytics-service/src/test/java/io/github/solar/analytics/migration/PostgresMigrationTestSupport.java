package io.github.solar.analytics.migration;

import io.github.solar.testfixtures.LegacyPriceEntities.LegacyProduct;
import io.github.solar.testfixtures.LegacyPriceEntities.LegacyHistory;
import org.hibernate.boot.MetadataSources;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.testcontainers.containers.PostgreSQLContainer;

import org.flywaydb.core.Flyway;
import lombok.extern.slf4j.Slf4j;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Инфраструктура только тестов: отдельная schema, реальные catalog queries и вызов настоящего Flyway. */
@Slf4j
final class PostgresMigrationTestSupport {
    final String schema = "migration_" + UUID.randomUUID().toString().replace("-", "");
    final JdbcTemplate jdbc;
    private final DriverManagerDataSource dataSource;
    private final PostgreSQLContainer<?> postgres;

    PostgresMigrationTestSupport(PostgreSQLContainer<?> postgres) {
        this.postgres = postgres;
        var admin = new JdbcTemplate(new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
        admin.execute("CREATE SCHEMA " + schema);
        String separator = postgres.getJdbcUrl().contains("?") ? "&" : "?";
        dataSource = new DriverManagerDataSource(postgres.getJdbcUrl() + separator + "currentSchema=" + schema,
                postgres.getUsername(), postgres.getPassword());
        jdbc = new JdbcTemplate(dataSource);
    }

    void createSqlLegacy() {
        new ResourceDatabasePopulator(new ClassPathResource("db/fixtures/legacy-price-schema.sql")).execute(dataSource);
    }

    void createHibernateLegacy() {
        var registry = new StandardServiceRegistryBuilder()
                .applySetting("hibernate.connection.url", dataSource.getUrl())
                .applySetting("hibernate.connection.username", postgres.getUsername())
                .applySetting("hibernate.connection.password", postgres.getPassword())
                .applySetting("hibernate.default_schema", schema)
                .applySetting("hibernate.hbm2ddl.auto", "create")
                .build();
        try (var factory = new MetadataSources(registry).addAnnotatedClass(LegacyProduct.class)
                .addAnnotatedClass(LegacyHistory.class).buildMetadata().buildSessionFactory()) {
            assertThat(factory.isOpen()).isTrue();
            log.info("HIBERNATE_CATALOG schema={}, globalUniqueIndexes={}", schema, globalUniqueCount());
        } finally {
            StandardServiceRegistryBuilder.destroy(registry);
        }
    }

    void seed() {
        jdbc.execute("ALTER TABLE products ALTER COLUMN id RESTART WITH 41");
        jdbc.execute("ALTER TABLE price_history ALTER COLUMN id RESTART WITH 101");
        jdbc.update("INSERT INTO products(external_id,title,current_price,updated_at) VALUES (?,?,?,?)",
                "steam-220", "Half-Life 2", new BigDecimal("12.34"), LocalDateTime.parse("2026-01-02T03:04:05.123456"));
        jdbc.update("INSERT INTO price_history(product_id,price,checked_at) VALUES (?,?,?)",
                41L, new BigDecimal("19.99"), LocalDateTime.parse("2025-12-31T23:59:59.654321"));
        jdbc.update("INSERT INTO price_history(product_id,price,checked_at) VALUES (?,?,?)",
                41L, new BigDecimal("12.34"), LocalDateTime.parse("2026-01-02T03:04:05.123456"));
    }

    // Это не замена production preflight: assertions доказывают только известную тестовую fixture перед явным baseline.
    void assertLegacyCatalog() {
        assertThat(jdbc.queryForList("SELECT tablename FROM pg_tables WHERE schemaname=? ORDER BY tablename",
                String.class, schema)).containsExactly("price_history", "products");
        assertThat(columns("products")).containsExactlyInAnyOrder("id", "external_id", "title", "current_price", "url", "updated_at");
        assertThat(columns("price_history")).containsExactlyInAnyOrder("id", "product_id", "price", "checked_at");
        assertThat(columnTypes("products")).containsExactlyInAnyOrder(
                "id:bigint:true:d", "external_id:character varying(255):true:", "title:character varying(255):true:",
                "current_price:numeric(10,2):true:", "url:character varying(512):false:",
                "updated_at:timestamp(6) without time zone:true:");
        assertThat(columnTypes("price_history")).containsExactlyInAnyOrder(
                "id:bigint:true:d", "product_id:bigint:true:", "price:numeric(10,2):true:",
                "checked_at:timestamp(6) without time zone:true:");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM pg_trigger WHERE tgrelid IN ('products'::regclass,'price_history'::regclass) AND NOT tgisinternal", Integer.class)).isZero();
        assertThat(globalUniqueCount()).isGreaterThanOrEqualTo(1);
        log.info("LEGACY_CATALOG schema={}, globalUniqueIndexes={}, uniqueConstraints={}", schema, globalUniqueCount(),
                jdbc.queryForList("SELECT conname,pg_get_constraintdef(oid) AS definition FROM pg_constraint WHERE conrelid='products'::regclass AND contype='u' ORDER BY conname"));
        assertThat(keys()).anySatisfy(row -> assertThat(row.get("definition").toString()).contains("FOREIGN KEY (product_id)").contains("REFERENCES products(id)"));
    }

    List<String> columnTypes(String table) {
        return jdbc.queryForList("""
                SELECT a.attname || ':' || format_type(a.atttypid,a.atttypmod) || ':' || a.attnotnull::text || ':' || a.attidentity::text
                FROM pg_attribute a WHERE a.attrelid=to_regclass(?) AND a.attnum>0 AND NOT a.attisdropped
                ORDER BY a.attnum
                """, String.class, table);
    }

    List<String> columns(String table) {
        return jdbc.queryForList("SELECT attname FROM pg_attribute WHERE attrelid=to_regclass(?) AND attnum>0 AND NOT attisdropped ORDER BY attnum",
                String.class, table);
    }

    List<Map<String, Object>> products() {
        return jdbc.queryForList("SELECT id,external_id,title,current_price,url,updated_at FROM products ORDER BY id");
    }

    List<Map<String, Object>> history() {
        return jdbc.queryForList("SELECT id,product_id,price,checked_at FROM price_history ORDER BY id");
    }

    List<Map<String, Object>> keys() {
        return jdbc.queryForList("""
                SELECT conname,contype,pg_get_constraintdef(oid) AS definition
                FROM pg_constraint WHERE conrelid IN ('products'::regclass,'price_history'::regclass)
                AND contype IN ('p','f') ORDER BY conname
                """);
    }

    Map<String, Object> sequence(String table) {
        String name = jdbc.queryForObject("SELECT pg_get_serial_sequence(?, 'id')", String.class, schema + "." + table);
        var values = jdbc.queryForMap("SELECT last_value,is_called FROM " + name);
        values.put("name", name);
        return values;
    }

    int globalUniqueCount() {
        return jdbc.queryForObject("""
                SELECT count(*) FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
                WHERE i.indrelid='products'::regclass AND i.indisunique AND NOT i.indisprimary
                AND i.indnkeyatts=1 AND a.attname='external_id' AND i.indexprs IS NULL AND i.indpred IS NULL
                """, Integer.class);
    }

    Flyway flyway(org.flywaydb.core.api.callback.Callback... callbacks) {
        return Flyway.configure().dataSource(dataSource).schemas(schema).defaultSchema(schema)
                .locations("classpath:db/migration").baselineOnMigrate(false).baselineVersion("1").callbacks(callbacks).load();
    }

    void baselineAfterFixturePreflight() {
        assertLegacyCatalog();
        // beforeBaseline.sql дополнительно проверяет production-контракт V1 перед записью baseline marker.
        flyway().baseline();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM flyway_schema_history WHERE type='BASELINE' AND version='1' AND success", Integer.class)).isEqualTo(1);
    }

    void migrate() {
        flyway().migrate();
    }
}
