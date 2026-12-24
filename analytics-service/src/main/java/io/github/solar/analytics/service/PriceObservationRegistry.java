package io.github.solar.analytics.service;

import io.github.solar.analytics.exception.EventContentConflictException;
import io.github.solar.analytics.exception.UnsupportedFingerprintVersionException;
import io.github.solar.analytics.validation.ProductPriceMessageValidator.PriceContext;
import io.github.solar.common.dto.ProductPriceMessage;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Arrays;
import java.util.Set;

/** Регистрирует проверенное наблюдение на JDBC-соединении текущей JPA-транзакции. */
@Component
@RequiredArgsConstructor
public class PriceObservationRegistry {

	private static final int CURRENT_VERSION = 1;
	private final JdbcTemplate jdbc;

	/**
	 * При конфликте читает маркер отдельным запросом, чтобы при READ COMMITTED увидеть commit конкурента.
	 *
	 * @param identity идентичность наблюдения
	 * @param message валидированное сообщение
	 * @param context проверенный контекст цены
	 * @return true при новой регистрации, false при совпадении с существующим маркером
	 * @throws EventContentConflictException если содержимое наблюдения изменилось
	 * @throws UnsupportedFingerprintVersionException если алгоритм маркера не поддерживается
	 */
	@Transactional(propagation = Propagation.MANDATORY)
	public boolean registerIfNew(ObservationIdentity identity, ProductPriceMessage message, PriceContext context) {
		byte[] fingerprint = PriceFingerprint.compute(CURRENT_VERSION, message, context);
		int inserted = switch (identity) {
			case ObservationIdentity.Event event -> jdbc.update("""
					INSERT INTO processed_price_messages (event_id, fingerprint, fingerprint_version, processed_at)
					VALUES (?, ?, ?, clock_timestamp())
					ON CONFLICT (event_id) DO NOTHING
					""", event.eventId(), fingerprint, CURRENT_VERSION);
			case ObservationIdentity.Record record -> jdbc.update("""
					INSERT INTO processed_price_messages (original_topic, original_partition, original_offset,
					                                      fingerprint, fingerprint_version, processed_at)
					VALUES (?, ?, ?, ?, ?, clock_timestamp())
					ON CONFLICT (original_topic, original_partition, original_offset) DO NOTHING
					""", record.originalTopic(), record.originalPartition(), record.originalOffset(), fingerprint, CURRENT_VERSION);
		};
		if (inserted == 1) {
			return true;
		}

		StoredFingerprint stored = switch (identity) {
			case ObservationIdentity.Event event -> readFingerprint("""
					SELECT fingerprint_version, fingerprint FROM processed_price_messages WHERE event_id = ?
					""", event.eventId());
			case ObservationIdentity.Record record -> readFingerprint("""
					SELECT fingerprint_version, fingerprint FROM processed_price_messages
					WHERE original_topic = ? AND original_partition = ? AND original_offset = ?
					""", record.originalTopic(), record.originalPartition(), record.originalOffset());
		};
		if (stored.version() != CURRENT_VERSION) {
			throw new UnsupportedFingerprintVersionException(stored.version(), Set.of(CURRENT_VERSION), identity);
		}
		if (!Arrays.equals(stored.bytes(), fingerprint)) {
			throw new EventContentConflictException();
		}
		return false;
	}

	private StoredFingerprint readFingerprint(String sql, Object... key) {
		return jdbc.queryForObject(sql, (rs, row) ->
				new StoredFingerprint(rs.getInt("fingerprint_version"), rs.getBytes("fingerprint")), key);
	}

	private record StoredFingerprint(int version, byte[] bytes) {
	}
}
