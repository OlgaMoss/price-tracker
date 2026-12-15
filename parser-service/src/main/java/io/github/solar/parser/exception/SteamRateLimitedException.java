package io.github.solar.parser.exception;

import lombok.Getter;

/**
 * Сигнал остановки обхода: cooldown после HTTP 429/503 не помещается в оставшийся HTTP retry budget.
 * Отличает позицию с уже начатым HTTP-запросом от позиции, заблокированной до первой попытки.
 */
@Getter
public class SteamRateLimitedException extends SteamApiException {

	private final boolean requestAttempted;

	/**
	 * Сохраняет причину серверного ограничения и состояние обработки текущей позиции.
	 *
	 * @param appId запрошенное приложение
	 * @param requestAttempted была ли начата HTTP-попытка текущего вызова
	 * @param cause последняя HTTP-ошибка текущего вызова либо причина сохранённого cooldown
	 */
	public SteamRateLimitedException(int appId, boolean requestAttempted, Throwable cause) {
		super("Серверный cooldown Steam не помещается в HTTP retry budget для appId=" + appId, cause);
		this.requestAttempted = requestAttempted;
	}
}
