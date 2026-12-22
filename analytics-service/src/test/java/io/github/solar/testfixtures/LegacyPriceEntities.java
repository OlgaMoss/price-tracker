package io.github.solar.testfixtures;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/** Прежние JPA mappings вне пакета analytics: Spring Boot не включает их в production entity scanning. */
public final class LegacyPriceEntities {
    /** Стабильная прежняя JPA fixture, независимая от будущего изменения production Product. */
    @Entity(name = "LegacyProductFixture")
    @Table(name = "products", indexes = @Index(name = "idx_products_external_id", columnList = "external_id", unique = true))
    public static class LegacyProduct {
        @Id @GeneratedValue(strategy = GenerationType.IDENTITY) Long id;
        @Column(name = "external_id", nullable = false, unique = true) String externalId;
        @Column(nullable = false) String title;
        @Column(name = "current_price", nullable = false, precision = 10, scale = 2) BigDecimal currentPrice;
        @Column(length = 512) String url;
        @Column(name = "updated_at", nullable = false) LocalDateTime updatedAt;
    }

    /** Стабильная прежняя история с FK по product_id и прежними типами. */
    @Entity(name = "LegacyHistoryFixture")
    @Table(name = "price_history", indexes = @Index(name = "idx_price_history_product_id", columnList = "product_id"))
    public static class LegacyHistory {
        @Id @GeneratedValue(strategy = GenerationType.IDENTITY) Long id;
        @ManyToOne(fetch = FetchType.LAZY) @JoinColumn(name = "product_id", nullable = false) LegacyProduct product;
        @Column(nullable = false, precision = 10, scale = 2) BigDecimal price;
        @Column(name = "checked_at", nullable = false) LocalDateTime checkedAt;
    }
}
