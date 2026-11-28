package io.github.solar.analytics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.core.env.MapPropertySource;
import org.springframework.mock.env.MockEnvironment;

import java.io.File;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Проверяет диагностику обязательных настроек PostgreSQL при старте analytics-service.
 */
class DatasourceStartupValidationTest {

    private static final String DEV_PASSWORD = "fixture-password";

    /** Штатная точка входа завершает отдельный процесс с безопасной диагностикой. */
    @Test
    void shouldExitWithSafeDiagnostic_WhenDatasourceUrlIsMissing(@TempDir Path tempDir) throws Exception {
        // Given
        Path outputFile = tempDir.resolve("startup.log");
        ProcessBuilder builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", runtimeClasspath(), AnalyticsServiceApplication.class.getName(),
                "--spring.config.location=classpath:/application.yaml");
        builder.environment().clear();
        builder.environment().put("SPRING_DATASOURCE_USERNAME", "fixture-user");
        builder.environment().put("SPRING_DATASOURCE_PASSWORD", DEV_PASSWORD);
        builder.redirectErrorStream(true);
        builder.redirectOutput(outputFile.toFile());

        // When
        Process process = builder.start();
        try {
            boolean exited = process.waitFor(30, TimeUnit.SECONDS);

            // Then
            assertThat(exited).as("Процесс должен завершиться за 30 секунд").isTrue();
            assertThat(process.exitValue()).isNotZero();
            String output = Files.readString(outputFile);
            assertThat(output.contains(DEV_PASSWORD)).as("Пароль не должен попадать в вывод").isFalse();
            assertThat(output).contains("Required datasource setting is missing or blank: SPRING_DATASOURCE_URL");
        } finally {
            process.destroyForcibly();
        }
    }

    private String runtimeClasspath() throws Exception {
        var entries = new ArrayList<String>();
        // Gradle запускает тесты через отдельный загрузчик, вне java.class.path worker-процесса.
        for (ClassLoader loader = getClass().getClassLoader(); loader != null; loader = loader.getParent()) {
            if (loader instanceof URLClassLoader urlLoader) {
                for (var url : urlLoader.getURLs()) {
                    entries.add(Path.of(url.toURI()).toString());
                }
            }
        }
        entries.addAll(Arrays.asList(System.getProperty("java.class.path").split(File.pathSeparator)));
        return String.join(File.pathSeparator, entries);
    }

    /** Полная конфигурация допускается к запуску. */
    @Test
    void shouldAcceptDatasourceSettings_WhenAllRequiredPropertiesArePresent() {
        // Given
        MockEnvironment environment = datasourceEnvironment();

        // When / Then
        assertThatCode(() -> AnalyticsServiceApplication.validateDatasource(environment))
                .doesNotThrowAnyException();
    }

    /** Диагностика называет пропущенную переменную без пароля. */
    @ParameterizedTest
    @CsvSource({
            "spring.datasource.url, SPRING_DATASOURCE_URL",
            "spring.datasource.username, SPRING_DATASOURCE_USERNAME",
            "spring.datasource.password, SPRING_DATASOURCE_PASSWORD"
    })
    void shouldNameRequiredSetting_WhenPropertyIsMissingOrBlank(String property, String envName) {
        // Given
        MockEnvironment missing = datasourceEnvironment();
        MapPropertySource settings = (MapPropertySource) missing.getPropertySources().get("datasource");
        settings.getSource().remove(property);
        MockEnvironment blank = datasourceEnvironment().withProperty(property, " ");

        // When / Then
        assertThatThrownBy(() -> AnalyticsServiceApplication.validateDatasource(missing))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Required datasource setting is missing or blank: " + envName);
        assertThatThrownBy(() -> AnalyticsServiceApplication.validateDatasource(blank))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Required datasource setting is missing or blank: " + envName);
    }

    private MockEnvironment datasourceEnvironment() {
        MockEnvironment environment = new MockEnvironment();
        environment.getPropertySources().addLast(new MapPropertySource("datasource", new HashMap<>(Map.of(
                "spring.datasource.url", "jdbc:postgresql://localhost/test",
                "spring.datasource.username", "fixture-user",
                "spring.datasource.password", DEV_PASSWORD))));
        return environment;
    }
}
