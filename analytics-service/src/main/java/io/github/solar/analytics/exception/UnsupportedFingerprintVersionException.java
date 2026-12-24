package io.github.solar.analytics.exception;

import io.github.solar.analytics.service.ObservationIdentity;
import lombok.Getter;

import java.util.Set;

/** Техническая несовместимость с алгоритмом сохранённого маркера наблюдения. */
@Getter
public final class UnsupportedFingerprintVersionException extends IllegalArgumentException {

	private static final String CATEGORY = "UNSUPPORTED_FINGERPRINT_VERSION";

	private final String category = CATEGORY;
	private final int storedVersion;
	private final Set<Integer> supportedVersions;
	private final ObservationIdentity identity;

	/**
	 * Оставляет идентичность доступной обработчику без вывода в текст ошибки.
	 *
	 * @param storedVersion версия алгоритма в маркере
	 * @param supportedVersions версии, доступные для сравнения
	 * @param identity идентичность наблюдения
	 */
	public UnsupportedFingerprintVersionException(int storedVersion, Set<Integer> supportedVersions,
			ObservationIdentity identity) {
		super(CATEGORY + ": версия " + storedVersion + ", поддерживаются " + supportedVersions);
		this.storedVersion = storedVersion;
		this.supportedVersions = Set.copyOf(supportedVersions);
		this.identity = identity;
	}
}
