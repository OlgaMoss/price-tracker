package io.github.solar.analytics.entity;

import io.github.solar.analytics.AnalyticsServiceApplication;
import io.github.solar.analytics.repository.PriceHistoryRepository;
import io.github.solar.analytics.repository.ProductRepository;
import jakarta.persistence.Column;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Table;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Проверяет production Flyway → Hibernate validate → JPA и повторный запуск только на Testcontainers PostgreSQL. */
@Testcontainers(disabledWithoutDocker = true)
class ProductJpaPostgresIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    private static final LocalDateTime UPDATED = LocalDateTime.parse("2026-01-02T03:04:05.123456");
    private static final LocalDateTime CHECKED = LocalDateTime.parse("2025-12-31T23:59:59.654321");
    private String schema;
    private String url;
    private DriverManagerDataSource dataSource;
    private JdbcTemplate jdbc;

    /** Создаёт отдельную schema; все подключения явно направляются в контейнер, включая Flyway. */
    @BeforeEach
    void setUp() {
        schema = "jpa_" + UUID.randomUUID().toString().replace("-", "");
        var admin = new JdbcTemplate(new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
        admin.execute("CREATE SCHEMA " + schema);
        url = postgres.getJdbcUrl() + (postgres.getJdbcUrl().contains("?") ? "&" : "?") + "currentSchema=" + schema;
        dataSource = new DriverManagerDataSource(url, postgres.getUsername(), postgres.getPassword());
        jdbc = new JdbcTemplate(dataSource);
    }

    /** Проверяет startup order, production validate и отсутствие изменений структуры при рестарте. */
    @Test
    void shouldValidateWithoutSchemaChanges_WhenApplicationRestarts() {
        // Given — перед первым запуском schema пуста; миграции запускает production autoconfiguration.
        Structure first;
        List<Map<String, Object>> migrations;
        try (var context = start()) {
            assertThat(context.getBean(Flyway.class).info().current().getVersion().getVersion()).isEqualTo("3");
            assertThat(context.getBean(EntityManagerFactory.class).isOpen()).isTrue();
            assertThat(jdbc.queryForList("SELECT version FROM flyway_schema_history WHERE success ORDER BY installed_rank", String.class))
                    .containsExactly("1", "2", "3");
            assertUniquenessCatalog();
            first = structure();
            migrations = jdbc.queryForList("SELECT * FROM flyway_schema_history ORDER BY installed_rank");
        }
        // When
        try (var context = start()) {
            // Then — сравниваются определения и OID constraints/indexes, не только число колонок.
            assertThat(context.getBean(EntityManagerFactory.class).isOpen()).isTrue();
            assertThat(structure()).isEqualTo(first);
            assertThat(jdbc.queryForList("SELECT * FROM flyway_schema_history ORDER BY installed_rank")).isEqualTo(migrations);
            assertUniquenessCatalog();
        }
    }

    /** Проверяет две страны, составной поиск и собственные historical snapshots после обновления Product. */
    @Test
    void shouldPersistOffersAndHistorySnapshots_WhenSameGameHasTwoCountries() {
        // Given
        try (var context = start()) {
            var products = context.getBean(ProductRepository.class);
            var histories = context.getBean(PriceHistoryRepository.class);
            Product ru = products.saveAndFlush(product("ru", "RUB", false, "100"));
            Product us = products.saveAndFlush(product("us", "USD", false, "5"));
            var rubHistory = histories.saveAndFlush(history(ru, "RUB", false, "100"));
            var usdHistory = histories.saveAndFlush(history(us, "USD", false, "5"));
            // When — меняется только текущее состояние; бизнес-сервис не вызывается в этом этапе.
            ru.setCurrentCurrency("USD");
            ru.setCurrentPrice(new BigDecimal("0"));
            ru.setCurrentIsFree(true);
            ru.setCurrencySequence(2L);
            products.saveAndFlush(ru);
            var reloadedRu = products.findByExternalIdAndCountryCode("steam-220", "ru").orElseThrow();
            var reloadedUs = products.findByExternalIdAndCountryCode("steam-220", "us").orElseThrow();
            // Then
            assertThat(products.count()).isEqualTo(2);
            assertThat(reloadedRu.getId()).isEqualTo(ru.getId()).isNotEqualTo(us.getId());
            assertThat(reloadedRu).extracting(Product::getCountryCode, Product::getCurrentCurrency,
                    Product::getCurrentIsFree, Product::getCurrencySequence).containsExactly("ru", "USD", true, 2L);
            assertThat(reloadedRu.getCurrentPrice()).isEqualByComparingTo("0");
            assertThat(reloadedRu.getTitle()).isEqualTo("Half-Life 2");
            assertThat(reloadedRu.getUrl()).isEqualTo("https://store.steampowered.com/app/220");
            assertThat(reloadedRu.getUpdatedAt()).isEqualTo(UPDATED);
            assertThat(reloadedUs.getId()).isEqualTo(us.getId());
            assertThat(reloadedUs.getCurrentCurrency()).isEqualTo("USD");
            assertThat(histories.findById(rubHistory.getId()).orElseThrow())
                    .extracting(PriceHistory::getCurrency, PriceHistory::getIsFree, PriceHistory::getCurrencySequence)
                    .containsExactly("RUB", false, 1L);
            assertThat(histories.findById(usdHistory.getId()).orElseThrow().getCurrency()).isEqualTo("USD");
            assertUniquenessCatalog();
        }
    }

    /** Проверяет реальный SQL unique violation для дубля пары, сохраняя ранее committed предложение. */
    @Test
    void shouldRejectDuplicatePair_WhenExternalIdAndCountryMatch() {
        // Given
        try (var context = start()) {
            var products = context.getBean(ProductRepository.class);
            var original = products.saveAndFlush(product("ru", "RUB", false, "100"));
            // When / Then
            assertThatThrownBy(() -> products.saveAndFlush(product("ru", "RUB", false, "80")))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasStackTraceContaining("uq_products_external_id_country_code");
            assertThat(products.count()).isEqualTo(1);
            assertThat(products.findById(original.getId()).orElseThrow().getCurrentPrice()).isEqualByComparingTo("100");
        }
    }

    /** Проверяет nullable бесплатность legacy и бесплатное состояние с nullable currency обеих сущностей. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldPreserveNullableContext_WhenJpaRoundTrips(boolean explicitlyFree) {
        // Given — ноль с неизвестной бесплатностью не становится true или false.
        Boolean free = explicitlyFree ? Boolean.TRUE : null;
        String currency = explicitlyFree ? null : "RUB";
        try (var context = start()) {
            var products = context.getBean(ProductRepository.class);
            var histories = context.getBean(PriceHistoryRepository.class);
            // When
            var product = products.saveAndFlush(product("ru", currency, free, "0.00"));
            var history = histories.saveAndFlush(history(product, currency, free, "0.00"));
            var loaded = products.findById(product.getId()).orElseThrow();
            var loadedHistory = histories.findById(history.getId()).orElseThrow();
            // Then
            assertThat(loaded.getCurrentIsFree()).isEqualTo(free);
            assertThat(loaded.getCurrentCurrency()).isEqualTo(currency);
            assertThat(loaded.getCurrencySequence()).isEqualTo(1L);
            assertThat(loadedHistory.getIsFree()).isEqualTo(free);
            assertThat(loadedHistory.getCurrency()).isEqualTo(currency);
            assertThat(loadedHistory.getCurrencySequence()).isEqualTo(1L);
            assertThat(loadedHistory.getPrice()).isEqualByComparingTo("0.00");
            assertThat(loadedHistory.getCheckedAt()).isEqualTo(CHECKED);
            assertThat(jdbc.queryForMap("SELECT current_is_free,current_currency FROM products WHERE id=?", product.getId()))
                    .containsEntry("current_is_free", free).containsEntry("current_currency", currency);
            assertThat(jdbc.queryForMap("SELECT is_free,currency,product_id FROM price_history WHERE id=?", history.getId()))
                    .containsEntry("is_free", free).containsEntry("currency", currency).containsEntry("product_id", product.getId());
        }
    }

    /** Проверяет чтение JPA legacy после production baseline preflight и V2 до инициализации JPA. */
    @Test
    void shouldReadLegacyContext_WhenFlywayMigratesBeforeJpa() {
        // Given — данные прежней схемы, без подстановки контекста в JPA или mapper.
        new ResourceDatabasePopulator(new ClassPathResource("db/fixtures/legacy-price-schema.sql")).execute(dataSource);
        jdbc.execute("ALTER TABLE products ALTER COLUMN id RESTART WITH 41");
        jdbc.execute("ALTER TABLE price_history ALTER COLUMN id RESTART WITH 101");
        jdbc.update("INSERT INTO products(external_id,title,current_price,url,updated_at) VALUES (?,?,?,?,?)",
                "steam-220", "Half-Life 2", new BigDecimal("12.34"), "https://store.steampowered.com/app/220", UPDATED);
        jdbc.update("INSERT INTO price_history(product_id,price,checked_at) VALUES (?,?,?)", 41L, new BigDecimal("19.99"), CHECKED);
        Flyway.configure().dataSource(dataSource).schemas(schema).defaultSchema(schema)
                .baselineOnMigrate(false).baselineVersion("1").load().baseline();
        // When
        try (var context = start()) {
            var product = context.getBean(ProductRepository.class).findByExternalIdAndCountryCode("steam-220", "ru").orElseThrow();
            var history = context.getBean(PriceHistoryRepository.class).findById(101L).orElseThrow();
            // Then
            assertThat(context.getBean(Flyway.class).info().current().getVersion().getVersion()).isEqualTo("3");
            assertThat(product.getId()).isEqualTo(41L);
            assertThat(product.getCurrentPrice()).isEqualByComparingTo("12.34");
            assertThat(product.getUpdatedAt()).isEqualTo(UPDATED);
            assertThat(product).extracting(Product::getCurrentCurrency, Product::getCurrentIsFree, Product::getCurrencySequence)
                    .containsExactly("RUB", null, 1L);
            assertThat(history.getId()).isEqualTo(101L);
            assertThat(history.getPrice()).isEqualByComparingTo("19.99");
            assertThat(history.getCheckedAt()).isEqualTo(CHECKED);
            assertThat(history).extracting(PriceHistory::getCurrency, PriceHistory::getIsFree, PriceHistory::getCurrencySequence)
                    .containsExactly("RUB", null, 1L);
            assertThat(jdbc.queryForObject("SELECT product_id FROM price_history WHERE id=101", Long.class)).isEqualTo(41L);
            assertUniquenessCatalog();
        }
    }

    /** Проверяет, что аннотации описывают составной unique и CHECK из реальных catalog metadata V2. */
    @Test
    void shouldMatchConstraintMetadata_WhenJpaUsesFlywaySchema() throws Exception {
        // Given
        try (var context = start()) {
            // When
            Table product = Product.class.getAnnotation(Table.class);
            Table history = PriceHistory.class.getAnnotation(Table.class);
            // Then
            assertThat(Product.class.getDeclaredField("externalId").getAnnotation(Column.class).unique()).isFalse();
            assertThat(product.indexes()).isEmpty();
            assertThat(product.uniqueConstraints()).hasSize(1);
            assertThat(product.uniqueConstraints()[0].columnNames()).containsExactly("external_id", "country_code");
            assertThat(Arrays.stream(product.check()).map(jakarta.persistence.CheckConstraint::name).toList())
                    .containsExactlyInAnyOrderElementsOf(checkNames("products"));
            assertThat(Arrays.stream(history.check()).map(jakarta.persistence.CheckConstraint::name).toList())
                    .containsExactlyInAnyOrderElementsOf(checkNames("price_history"));
            assertUniquenessCatalog();
        }
    }

    private ConfigurableApplicationContext start() {
        var context = new SpringApplicationBuilder(AnalyticsServiceApplication.class).web(WebApplicationType.NONE)
                .run("--spring.datasource.url=" + url, "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(), "--spring.flyway.url=" + url,
                        "--spring.flyway.user=" + postgres.getUsername(), "--spring.flyway.password=" + postgres.getPassword(),
                        "--spring.flyway.schemas=" + schema, "--spring.flyway.default-schema=" + schema,
                        "--spring.flyway.baseline-on-migrate=false", "--spring.jpa.properties.hibernate.default_schema=" + schema,
                        "--spring.kafka.listener.auto-startup=false", "--spring.main.banner-mode=off");
        // ddl-auto намеренно не переопределяется тестом: проверяется production application.yaml.
        assertThat(context.getEnvironment().getProperty("spring.jpa.hibernate.ddl-auto")).isEqualTo("validate");
        return context;
    }

    private void assertUniquenessCatalog() {
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
                WHERE i.indrelid='products'::regclass AND i.indisunique AND i.indnkeyatts=1 AND a.attname='external_id'
                """, Integer.class)).isZero();
        assertThat(jdbc.queryForList("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='products'::regclass AND contype='u'", String.class))
                .containsExactly("UNIQUE (external_id, country_code)");
    }

    private List<String> checkNames(String table) {
        return jdbc.queryForList("SELECT conname FROM pg_constraint WHERE conrelid=to_regclass(?) AND contype='c'", String.class, table);
    }

    private Structure structure() {
        return new Structure(jdbc.queryForList("""
                SELECT a.attrelid::regclass::text AS table_name,a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,a.attidentity
                FROM pg_attribute a WHERE a.attrelid IN ('products'::regclass,'price_history'::regclass) AND a.attnum>0 AND NOT a.attisdropped
                ORDER BY table_name,a.attnum
                """), jdbc.queryForList("""
                SELECT conrelid::regclass::text AS table_name,oid::bigint AS oid,conname,pg_get_constraintdef(oid)
                FROM pg_constraint WHERE conrelid IN ('products'::regclass,'price_history'::regclass) ORDER BY oid
                """), jdbc.queryForList("""
                SELECT indexrelid::bigint AS oid,pg_get_indexdef(indexrelid)
                FROM pg_index WHERE indrelid IN ('products'::regclass,'price_history'::regclass) ORDER BY indexrelid
                """));
    }

    private static Product product(String country, String currency, Boolean free, String price) {
        return Product.builder().externalId("steam-220").countryCode(country).title("Half-Life 2")
                .currentPrice(new BigDecimal(price)).currentCurrency(currency).currentIsFree(free).currencySequence(1L)
                .url("https://store.steampowered.com/app/220").updatedAt(UPDATED).build();
    }

    private static PriceHistory history(Product product, String currency, Boolean free, String price) {
        return PriceHistory.builder().product(product).price(new BigDecimal(price)).checkedAt(CHECKED)
                .currency(currency).isFree(free).currencySequence(1L).build();
    }

    /** Полный структурный снимок двух таблиц без статистики и изменяемых счётчиков. */
    private record Structure(List<Map<String, Object>> columns, List<Map<String, Object>> constraints,
                             List<Map<String, Object>> indexes) {
    }
}
