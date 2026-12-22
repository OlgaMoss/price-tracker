package io.github.solar.analytics.entity;

import jakarta.persistence.Column;
import jakarta.persistence.CheckConstraint;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * JPA-сущность записи истории цены товара.
 * Валюта, бесплатность и последовательность принадлежат самому историческому snapshot.
 */
@Entity
@Table(name = "price_history", indexes = {
		@Index(name = "idx_price_history_product_id", columnList = "product_id")
}, check = {
		@CheckConstraint(name = "ck_price_history_currency", constraint = "currency IS NULL OR currency ~ '^[A-Z]{3}$'"),
		@CheckConstraint(name = "ck_price_history_paid_currency", constraint = "is_free IS DISTINCT FROM FALSE OR currency IS NOT NULL"),
		@CheckConstraint(name = "ck_price_history_free_price", constraint = "is_free IS DISTINCT FROM TRUE OR price=0"),
		@CheckConstraint(name = "ck_price_history_currency_sequence", constraint = "currency_sequence>=1")
})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PriceHistory {

	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	private Long id;

	@ManyToOne(fetch = FetchType.LAZY)
	@JoinColumn(name = "product_id", nullable = false)
	private Product product;

	@Column(name = "price", nullable = false, precision = 10, scale = 2)
	private BigDecimal price;

	@Column(name = "currency", nullable = true, length = 3)
	private String currency;

	@Column(name = "is_free", nullable = true)
	private Boolean isFree;

	@Column(name = "currency_sequence", nullable = false)
	private Long currencySequence;

	@Column(name = "checked_at", nullable = false)
	private LocalDateTime checkedAt;
}
