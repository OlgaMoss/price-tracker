package io.github.solar.analytics.service;

import io.github.solar.analytics.exception.InvalidProductPriceMessageException;

import java.util.Objects;
import java.util.UUID;

/** Две взаимоисключающие формы идентичности наблюдения цены. */
public sealed interface ObservationIdentity {

	/** Идентичность v3 сохраняется при смене Kafka key и координат. */
	record Event(UUID eventId) implements ObservationIdentity {
		public Event {
			Objects.requireNonNull(eventId, "eventId");
		}
	}

	/** Для legacy и v2 требуется полная тройка координат исходной записи. */
	record Record(String originalTopic, Integer originalPartition, Long originalOffset) implements ObservationIdentity {
		public Record {
			if (originalTopic == null || originalTopic.isBlank()) {
				throw new InvalidProductPriceMessageException("originalTopic", "требуется топик Kafka");
			}
			if (originalPartition == null || originalPartition < 0) {
				throw new InvalidProductPriceMessageException("originalPartition", "требуется неотрицательный номер раздела");
			}
			if (originalOffset == null || originalOffset < 0) {
				throw new InvalidProductPriceMessageException("originalOffset", "требуется неотрицательное смещение");
			}
		}
	}
}
