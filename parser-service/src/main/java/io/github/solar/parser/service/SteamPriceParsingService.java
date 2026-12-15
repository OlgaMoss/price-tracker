package io.github.solar.parser.service;

import io.github.solar.common.dto.ProductPriceMessage;
import io.github.solar.parser.client.SteamApiClient;
import io.github.solar.parser.config.SteamParserProperties;
import io.github.solar.parser.exception.IncompleteSteamPriceException;
import io.github.solar.parser.exception.PricePublishingException;
import io.github.solar.parser.exception.SteamApiException;
import io.github.solar.parser.exception.SteamRateLimitedException;
import io.github.solar.parser.kafka.RawPriceProducer;
import io.github.solar.parser.mapper.SteamPriceMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;

import static io.github.solar.parser.service.ParsingResult.StopReason.*;

/**
 * Оркестратор парсинга: запрашивает цены из Steam API и публикует их в Kafka.
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class SteamPriceParsingService {

	private final SteamApiClient steamApiClient;
	private final RawPriceProducer rawPriceProducer;
	private final SteamParserProperties properties;

	/**
	 * Последовательно обходит позиции списка, изолируя локальные ошибки игр.
	 * Ошибки Steam и неполной цены учитываются как failed с продолжением; отказ публикации Kafka
	 * или неожиданная ошибка останавливают обход. Блокирующий cooldown Steam даёт RATE_LIMITED;
	 * позиция без начатого HTTP-запроса остаётся notProcessed. Прерывание сохраняет interrupt flag.
	 * Подтверждённые публикации не отменяются, каждая позиция обрабатывается не более одного раза.
	 *
	 * @return новый результат обхода с четырьмя счётчиками и причиной завершения
	 */
	public ParsingResult parseAndPublishAll() {
		List<Integer> appIds = List.copyOf(properties.getAppIds());
		log.info("Старт парсинга Steam: appCount={}, countryCode={}", appIds.size(), properties.getCountryCode());
		int published = 0;
		int skipped = 0;
		int failed = 0;

		for (int appId : appIds) {
			if (Thread.currentThread().isInterrupted()) {
				return finish(published, skipped, failed, appIds.size(), INTERRUPTED);
			}

			Optional<ProductPriceMessage> message = Optional.empty();
			try {
				var appData = steamApiClient.fetchAppDetails(appId);
				if (appData.isEmpty()) {
					skipped++;
					log.info("Steam API не вернул данные, пропускаем appId={}", appId);
				} else {
					message = Optional.of(SteamPriceMapper.toProductPriceMessage(appData.get())
							.orElseThrow(() -> new IncompleteSteamPriceException("Отсутствует steam_appid")));
				}
			} catch (SteamRateLimitedException e) {
				log.error("Обход остановлен из-за cooldown Steam: appId={}, причина={}", appId, e.getMessage(), e);
				if (isInterrupted(e)) {
					return finish(published, skipped, failed + 1, appIds.size(), INTERRUPTED);
				}
				return finish(published, skipped, failed + (e.isRequestAttempted() ? 1 : 0), appIds.size(), RATE_LIMITED);
			} catch (SteamApiException | IncompleteSteamPriceException e) {
				failed++;
				log.error("Ошибка получения или маппинга Steam: appId={}, причина={}", appId, e.getMessage(), e);
				if (isInterrupted(e)) {
					return finish(published, skipped, failed, appIds.size(), INTERRUPTED);
				}
			} catch (RuntimeException e) {
				log.error("Неожиданная ошибка обработки Steam: appId={}, причина={}", appId, e.getMessage(), e);
				return finish(published, skipped, failed + 1, appIds.size(),
						isInterrupted(e) ? INTERRUPTED : UNEXPECTED_FAILURE);
			}

			if (message.isPresent()) {
				if (Thread.currentThread().isInterrupted()) {
					return finish(published, skipped, failed + 1, appIds.size(), INTERRUPTED);
				}
				try {
					rawPriceProducer.publish(message.get());
					published++;
				} catch (RuntimeException e) {
					log.error("Ошибка публикации Kafka: appId={}, причина={}", appId, e.getMessage(), e);
					var reason = isInterrupted(e) ? INTERRUPTED
							: e instanceof PricePublishingException ? KAFKA_FAILURE : UNEXPECTED_FAILURE;
					return finish(published, skipped, failed + 1, appIds.size(), reason);
				}
			}

			if (Thread.currentThread().isInterrupted()) {
				return finish(published, skipped, failed, appIds.size(), INTERRUPTED);
			}
			if (published + skipped + failed < appIds.size()) {
				try {
					Thread.sleep(properties.getRequestDelayMs());
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					log.error("Парсинг прерван во время задержки после appId={}", appId, e);
					return finish(published, skipped, failed, appIds.size(), INTERRUPTED);
				} catch (RuntimeException e) {
					log.error("Ошибка задержки после appId={}", appId, e);
					return finish(published, skipped, failed, appIds.size(), UNEXPECTED_FAILURE);
				}
			}
		}
		return finish(published, skipped, failed, appIds.size(),
				Thread.currentThread().isInterrupted() ? INTERRUPTED : COMPLETED);
	}

	private boolean isInterrupted(Throwable error) {
		for (Throwable cause = error; cause != null; cause = cause.getCause()) {
			if (cause instanceof InterruptedException) {
				Thread.currentThread().interrupt();
				return true;
			}
		}
		return Thread.currentThread().isInterrupted();
	}

	private ParsingResult finish(int published, int skipped, int failed, int total, ParsingResult.StopReason reason) {
		ParsingResult result = new ParsingResult(published, skipped, failed, total - published - skipped - failed, reason);
		log.info("Парсинг завершён: published={}, skipped={}, failed={}, notProcessed={}, stopReason={}",
				result.getPublished(), result.getSkipped(), result.getFailed(), result.getNotProcessed(), result.getStopReason());
		return result;
	}
}
