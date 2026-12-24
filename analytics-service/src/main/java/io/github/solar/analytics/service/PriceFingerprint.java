package io.github.solar.analytics.service;

import io.github.solar.analytics.validation.ProductPriceMessageValidator.PriceContext;
import io.github.solar.common.dto.ProductPriceMessage;

import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/** Вычисляет версионированный отпечаток бизнес-полей наблюдения за ценой. */
public final class PriceFingerprint {

	private PriceFingerprint() {
	}

	/**
	 * Вычисляет SHA-256 по проверенному сообщению и его контексту, включая значения legacy.
	 *
	 * @param version версия канонического представления, независимая от версии Kafka-сообщения
	 * @param message сообщение после успешной валидации
	 * @param context результат валидации этого сообщения
	 * @return 32 байта SHA-256
	 * @throws IllegalArgumentException если версия отпечатка не поддерживается
	 */
	public static byte[] compute(int version, ProductPriceMessage message, PriceContext context) {
		if (version != 1) {
			throw new IllegalArgumentException("Неподдерживаемая версия отпечатка: " + version);
		}
		MessageDigest digest;
		try {
			digest = MessageDigest.getInstance("SHA-256");
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException("SHA-256 недоступен", e);
		}

		// Порядок и кодирование полей v1 должны оставаться неизменными при добавлении новых версий.
		ByteBuffer length = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.BIG_ENDIAN);
		append(digest, length, message.getExternalId());
		append(digest, length, context.countryCode());
		append(digest, length, message.getPrice().setScale(2, RoundingMode.UNNECESSARY).toPlainString());
		append(digest, length, context.currency());
		append(digest, length, context.isFree() == null ? null : context.isFree().toString());
		append(digest, length, message.getTitle());
		append(digest, length, message.getUrl());
		return digest.digest();
	}

	/** Длина в байтах UTF-8 разделяет соседние поля, а -1 отличает null от пустой строки. */
	private static void append(MessageDigest digest, ByteBuffer length, String value) {
		byte[] bytes = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
		digest.update(length.putInt(0, bytes == null ? -1 : bytes.length).array());
		if (bytes != null) {
			digest.update(bytes);
		}
	}
}
