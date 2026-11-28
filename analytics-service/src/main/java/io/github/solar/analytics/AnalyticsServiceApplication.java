package io.github.solar.analytics;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

/**
 * Точка входа микросервиса аналитики цен.
 * Слушает топик Kafka {@code raw-prices}, сохраняет историю в PostgreSQL
 * и определяет снижение цены для последующей публикации в {@code price-drops}.
 */
@SpringBootApplication
public class AnalyticsServiceApplication {

	public static void main(String[] args) {
		SpringApplication application = new SpringApplication(AnalyticsServiceApplication.class);
		application.addInitializers(context -> validateDatasource(context.getEnvironment()));
		application.run(args);
	}

	static void validateDatasource(Environment environment) {
		requireDatasourceProperty(environment, "spring.datasource.url", "SPRING_DATASOURCE_URL");
		requireDatasourceProperty(environment, "spring.datasource.username", "SPRING_DATASOURCE_USERNAME");
		requireDatasourceProperty(environment, "spring.datasource.password", "SPRING_DATASOURCE_PASSWORD");
	}

	private static void requireDatasourceProperty(Environment environment, String propertyName, String envName) {
		if (!StringUtils.hasText(environment.getProperty(propertyName))) {
			throw new IllegalStateException("Required datasource setting is missing or blank: " + envName);
		}
	}
}
