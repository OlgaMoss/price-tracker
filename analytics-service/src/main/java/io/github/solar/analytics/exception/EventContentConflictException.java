package io.github.solar.analytics.exception;

/** Постоянная ошибка повторного использования идентичности с другим бизнес-содержимым. */
public class EventContentConflictException extends RuntimeException {

	public EventContentConflictException() {
		super("Содержимое наблюдения отличается от ранее зарегистрированного");
	}
}
