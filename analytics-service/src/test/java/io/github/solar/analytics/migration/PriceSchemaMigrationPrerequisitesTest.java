package io.github.solar.analytics.migration;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.util.ClassUtils;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/** Отделяет отсутствие Flyway/V1/V2 от недоступности Docker и от ошибок компиляции. */
class PriceSchemaMigrationPrerequisitesTest {

    /** Проверяет фактическую конфигурацию analytics: отсутствие свойства сохраняет Flyway default false. */
    @Test
    void shouldDisableAutomaticBaseline_WhenAnalyticsConfigurationIsLoaded() {
        // Given
        var yaml = new org.springframework.beans.factory.config.YamlPropertiesFactoryBean();
        yaml.setResources(new org.springframework.core.io.ClassPathResource("application.yaml"));
        // When
        String baseline = yaml.getObject().getProperty("spring.flyway.baseline-on-migrate", "false");
        // Then
        assertThat(baseline).isEqualTo("false");
    }

    /** Проверяет наличие настоящего Flyway runtime без добавления зависимости на этапе RED. */
    @Test
    void shouldProvideFlywayRuntime_WhenAnalyticsOwnsSchemaMigrations() {
        // Given
        String type = "org.flywaydb.core.Flyway";
        // When
        boolean available = ClassUtils.isPresent(type, getClass().getClassLoader());
        // Then
        assertThat(available).as("Flyway runtime должен быть добавлен на этапе GREEN migration").isTrue();
    }

    /** Проверяет наличие ровно одной production V1 и V2, не закрепляя текстовое описание файлов. */
    @Test
    void shouldProvideV1AndV2_WhenMigrationResourcesArePackaged() throws Exception {
        // Given
        var resolver = new PathMatchingResourcePatternResolver();
        // When
        var names = Arrays.stream(resolver.getResources("classpath*:db/migration/V*.sql"))
                .map(resource -> resource.getFilename()).toList();
        // Then
        org.junit.jupiter.api.Assertions.assertAll(
                () -> assertThat(names.stream().filter(name -> name.matches("V1__.+\\.sql")).toList()).hasSize(1),
                () -> assertThat(names.stream().filter(name -> name.matches("V2__.+\\.sql")).toList()).hasSize(1));
    }
}
