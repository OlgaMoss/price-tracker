package io.github.solar.analytics.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.CheckConstraint;
import jakarta.persistence.UniqueConstraint;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * JPA-сущность товара Steam с актуальной ценой.
 * Предложение идентифицируется игрой и страной; Flyway управляет ограничениями схемы.
 */
@Entity
@Table(name = "products", uniqueConstraints = {
		@UniqueConstraint(name = "uq_products_external_id_country_code", columnNames = {"external_id", "country_code"})
}, check = {
		@CheckConstraint(name = "ck_products_country", constraint = "country_code ~ '^[a-z]{2}$'"),
		@CheckConstraint(name = "ck_products_currency", constraint = "current_currency IS NULL OR current_currency ~ '^[A-Z]{3}$'"),
		@CheckConstraint(name = "ck_products_paid_currency", constraint = "current_is_free IS DISTINCT FROM FALSE OR current_currency IS NOT NULL"),
		@CheckConstraint(name = "ck_products_free_price", constraint = "current_is_free IS DISTINCT FROM TRUE OR current_price=0"),
		@CheckConstraint(name = "ck_products_currency_sequence", constraint = "currency_sequence>=1")
})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Product {

	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	private Long id;

	@Column(name = "external_id", nullable = false)
	private String externalId;

	@Column(name = "country_code", nullable = false, length = 2)
	private String countryCode;

	@Column(name = "current_currency", nullable = true, length = 3)
	private String currentCurrency;

	// NULL сохраняет неизвестную бесплатность legacy и не подтверждает платность.
	@Column(name = "current_is_free", nullable = true)
	private Boolean currentIsFree;

	@Column(name = "currency_sequence", nullable = false)
	private Long currencySequence;

	@Column(name = "title", nullable = false)
	private String title;

	@Column(name = "current_price", nullable = false, precision = 10, scale = 2)
	private BigDecimal currentPrice;

	@Column(name = "url", length = 512)
	private String url;

	@Column(name = "updated_at", nullable = false)
	private LocalDateTime updatedAt;
}
