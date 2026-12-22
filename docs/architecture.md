# Реализованная архитектура

Исходное описание сверено с commit `ab635693ca71375ea41b76ad44369a3c88440dbe`
для [DOC-01](https://github.com/OlgaMoss/price-tracker/issues/25).
Контракт обхода и режимы запуска актуализированы по реализации [BUG-03](https://github.com/OlgaMoss/price-tracker/issues/11).
Это описание кода, а не подтверждение развёртывания или успешного сквозного запуска.
[Режимы запуска и конфигурация](running.md) описаны отдельно.

## Модули и приложения

[settings.gradle](../settings.gradle) подключает `common`, `parser-service`, `analytics-service`.
[build.gradle](../build.gradle) задаёт Java toolchain 26 и Spring Boot plugin 4.1.0.

| Модуль | Роль и исходники |
| --- | --- |
| `common` | Java-библиотека: [build.gradle](../common/build.gradle), общий DTO [ProductPriceMessage](../common/src/main/java/io/github/solar/common/dto/ProductPriceMessage.java). Собственного приложения нет |
| `parser-service` | Boot plugin в [build.gradle](../parser-service/build.gradle); entry point [ParserServiceApplication.main](../parser-service/src/main/java/io/github/solar/parser/ParserServiceApplication.java). Включает scheduling и привязку `SteamParserProperties` |
| `analytics-service` | Boot plugin в [build.gradle](../analytics-service/build.gradle); entry point [AnalyticsServiceApplication.main](../analytics-service/src/main/java/io/github/solar/analytics/AnalyticsServiceApplication.java) |

Оба сервиса зависят от `common`. Корневой проект отдельного Boot приложения не содержит.

## Фактический поток

Диаграмма показывает передачу данных и вызовы обработки, а не порядок старта процессов.
Scheduler и RunOnce — альтернативные инициаторы одного обхода; CronJob запускает процесс RunOnce.
Планируемые компоненты в диаграмму не включены.

```mermaid
flowchart LR
    Scheduler["SteamPriceParserScheduler"] --> Parsing["SteamPriceParsingService"]
    CronJob["K8s CronJob"] --> RunOnce["RunOnceParserRunner"]
    RunOnce --> Parsing
    Parsing --> Client["SteamApiClient"]
    Steam["Steam Store API /api/appdetails"] -->|HTTP response| Client
    Client --> Mapper["SteamPriceMapper"]
    Mapper --> Producer["RawPriceProducer"]
    Producer -->|ProductPriceMessage| Kafka["Kafka: raw-prices"]
    Kafka --> Consumer["ProductPriceConsumer"]
    Consumer --> Analysis["PriceAnalysisService"]
    Analysis -->|JPA transaction| DB[("PostgreSQL: products, price_history")]
```

| Этап | Реализация и подтверждение |
| --- | --- |
| HTTP-запрос | [SteamApiClient.fetchAppDetails](../parser-service/src/main/java/io/github/solar/parser/client/SteamApiClient.java): GET `appdetails` с `appids`, `cc` (страна) и `l=russian`. [ParserBeanConfig](../parser-service/src/main/java/io/github/solar/parser/config/ParserBeanConfig.java) создаёт `RestClient` и `ObjectMapper` |
| Обход | [SteamPriceParsingService.parseAndPublishAll](../parser-service/src/main/java/io/github/solar/parser/service/SteamPriceParsingService.java) последовательно обходит снимок настроенных `appIds`, выдерживает задержку между запросами и возвращает `ParsingResult`. Локальная ошибка игры не блокирует следующую; условия остановки описаны ниже |
| Маппинг | [SteamPriceMapper.toProductPriceMessage](../parser-service/src/main/java/io/github/solar/parser/mapper/SteamPriceMapper.java) создаёт `steam-{appId}`, название, цену и URL магазина. При `is_free=true` цена `0.00`; отсутствие денежной цены без явной бесплатности вызывает `IncompleteSteamPriceException` и учитывается сервисом как `failed`. Иначе используется `BigDecimal.valueOf(finalPrice, 2)` |
| Публикация | [RawPriceProducer.publish](../parser-service/src/main/java/io/github/solar/parser/kafka/RawPriceProducer.java) вызывает `KafkaTemplate.send(...).get()`. Ключ — `externalId:countryCode`, топик из `steam.parser.kafka-topic`, по умолчанию `raw-prices` |
| Потребление | [ProductPriceConsumer.listenProductPrices](../analytics-service/src/main/java/io/github/solar/analytics/kafka/ProductPriceConsumer.java) слушает топик из `analytics.kafka.raw-prices-topic` (по умолчанию `raw-prices`) в группе из `spring.kafka.consumer.group-id` (по умолчанию `analytics-group`); вызывает `PriceAnalysisService`, пробрасывает ошибки валидации без изменения, остальные оборачивает в `KafkaMessageProcessingException` |
| Хранение | [PriceAnalysisService.analyzePrice](../analytics-service/src/main/java/io/github/solar/analytics/service/PriceAnalysisService.java) имеет `@Transactional`. [ProductRepository](../analytics-service/src/main/java/io/github/solar/analytics/repository/ProductRepository.java) ищет по паре `externalId` и `countryCode`; [PriceHistoryRepository](../analytics-service/src/main/java/io/github/solar/analytics/repository/PriceHistoryRepository.java) сохраняет историю |

Для переопределения маршрута передайте аргументы запуска analytics-service
`--analytics.kafka.raw-prices-topic=raw-prices-dev` и
`--spring.kafka.consumer.group-id=analytics-dev`. При смене топика настройте
`steam.parser.kafka-topic` у parser-service на то же имя. Если у выбранной
группы нет сохранённых offsets для топика, consumer начинает с `earliest`.

## Результат обхода и ошибки

[ParsingResult](../parser-service/src/main/java/io/github/solar/parser/service/ParsingResult.java)
— неизменяемый результат одного вызова сервиса. Каждая позиция исходного списка учитывается ровно один раз,
включая повторяющиеся `appId`; сумма четырёх счётчиков равна размеру списка на начало обхода.

| Счётчик | Значение |
| --- | --- |
| `published` | Публикация сообщения успешно подтверждена |
| `skipped` | Штатное отсутствие данных: Steam вернул `success=false` |
| `failed` | Техническая ошибка обработки начатой позиции |
| `notProcessed` | Обработка позиции не началась из-за остановки обхода |

Окончательная локальная HTTP-ошибка (кроме блокирующего cooldown), некорректный JSON, отсутствие обязательных `data`/`steam_appid` при `success=true`
или неполная денежная цена дают `failed`, после чего сервис продолжает обход.
Публикация Kafka обрабатывается отдельно: `PricePublishingException` останавливает обход
с `stopReason=KAFKA_FAILURE`; текущая позиция становится `failed`, оставшиеся — `notProcessed`.
Неожиданный `RuntimeException` останавливает работу с `UNEXPECTED_FAILURE`;
если ошибка произошла при обработке позиции, она учитывается как `failed`.
`COMPLETED` означает достижение конца списка и допускает локальные ошибки.

Прерывание запроса, ожидания публикации или межигровой задержки останавливает обход
с `INTERRUPTED` и сохранением interrupt flag. Незавершённая текущая позиция учитывается как `failed`;
при прерывании между играми результаты завершённых позиций не меняются, а остальные — `notProcessed`.
При установленном flag до начала обхода все позиции остаются `notProcessed`.
Подтверждённые публикации не отменяются и внутри обхода не повторяются.

Сервис журналирует причины с запрошенным `appId` и итог со всеми счётчиками и `stopReason`.
RunOnce использует этот результат для exit code: `0` только при `COMPLETED` и `failed=0`, иначе `1`.
Scheduler после локальной ошибки Steam или отказа Kafka остаётся работающим;
следующий запуск начинает полный обход с новым результатом и независимыми счётчиками.
Расписание не меняется; подробности завершения процесса — в [режимах запуска](running.md).
HTTP retry реализован в SteamHttpRetryExecutor; checkpoints и дедупликация между запусками не реализованы.

## Контракт и идентичность товара

[ProductPriceMessage](../common/src/main/java/io/github/solar/common/dto/ProductPriceMessage.java)
передаётся как JSON. Пример записи v2 для ключа `steam-220:ru` в `raw-prices` из [BUG-04](https://github.com/OlgaMoss/price-tracker/issues/12).

```json
{
  "externalId": "steam-220",
  "title": "Half-Life 2",
  "price": 80.00,
  "url": "https://store.steampowered.com/app/220",
  "schemaVersion": 2,
  "countryCode": "ru",
  "currency": "RUB",
  "isFree": false
}
```

- `externalId` идентифицирует игру. `countryCode` содержит две строчные латинские буквы.
  Клиент один раз читает страну перед HTTP-запросом и передаёт то же значение в `cc` и в контекст ответа.
  У одной игры могут одновременно существовать предложения `steam-220:ru` и `steam-220:us`.
- Для платной игры `isFree=false`. Валюта берётся из `price_overview.currency` Steam и должна состоять
  из трёх заглавных латинских букв. Страна не задаёт валюту. Конвертации нет.
  Нулевая цена допустима и сохраняет явную платность.
- При `is_free=true` маппер передаёт `isFree=true` и `price=0.00`. Без `price_overview` валюта равна
  `null`. Пустая строка недопустима. Успешный ответ без `is_free` или без валюты платной игры
  считается неполным и не публикуется.
- Аналитика проверяет сообщение до поиска в БД. Для цены требуется точное представление в
  `numeric(10,2)` от 0 до 99999999.99 без округления. Значение `12.340` допустимо, `12.345` отклоняется.
- Legacy распознаётся только при отсутствии **всех четырёх** полей `schemaVersion`, `countryCode`,
  `currency`, `isFree`. Jackson сохраняет сведения о присутствии поля, включая явный JSON `null`.
  [Валидатор](../analytics-service/src/main/java/io/github/solar/analytics/validation/ProductPriceMessageValidator.java)
  возвращает `PriceContext(ru, RUB, null)` для старых сообщений без изменения DTO.
  Неизвестная версия, неполные обязательные поля v2 и явные null вместо обязательных значений
  не получают legacy defaults. Старые поля также проходят проверку.

## Текущее состояние и история цен

[Product](../analytics-service/src/main/java/io/github/solar/analytics/entity/Product.java)
хранит уникальную пару `(external_id, country_code)`, текущие `current_price`, `current_currency`,
`current_is_free`, `currency_sequence`. Валюта не входит в уникальность или Kafka key.
[PriceHistory](../analytics-service/src/main/java/io/github/solar/analytics/entity/PriceHistory.java)
связана с предложением через индексированный `product_id`. Каждая запись содержит собственные
`price`, `currency`, `is_free`, `currency_sequence` и `checked_at`. Смена текущей валюты сохраняет прежние снимки.

| Наблюдение | Действие PriceAnalysisService |
| --- | --- |
| Первое для пары | Создать предложение и историю с последовательностью 1 |
| Изменилась валюта, бесплатность или обе сразу | Увеличить номер на 1 и записать историю даже при той же сумме. Суммы не сравнивать |
| Изменилась только сумма | Обновить предложение и записать историю с прежним номером |
| Все три значения совпали | Пропустить запись. Масштаб BigDecimal не влияет на численное равенство |

Снижение логируется только при уменьшении цены внутри одной последовательности с одинаковой
известной валютой и явным `isFree=false` с обеих сторон.
Для платных наблюдений 100 → 80 RUB, 5 → 4 USD, 70 RUB номера равны 1, 1, 2, 2, 3.
Снижения возникают только при 100 → 80 и 5 → 4. Переходы `false → true`, `true → false`
и `null → false` начинают новую последовательность. Для legacy бесплатность неизвестна при любой сумме.

Название и URL при обновлении сохраняются. `updatedAt` и `checkedAt` формируются через
`LocalDateTime.now()` во время обработки. Время наблюдения Steam и явная UTC-семантика отсутствуют.
Данные принадлежат analytics-service. [Flyway](../analytics-service/src/main/resources/db/migration)
создаёт исходную схему V1 и применяет V2 до проверки Hibernate `ddl-auto: validate`.
Для существующей схемы обязателен [отдельный preflight и явный baseline](running.md#rollout-bug-04).
Сквозной [тест](../analytics-service/src/test/java/io/github/solar/analytics/kafka/SteamPriceEndToEndTest.java)
использует WireMock, Kafka и PostgreSQL.

## Снижения и границы надёжности

В `PriceAnalysisService.updateExistingProduct` снижение только логируется; публикация
в `price-drops` оставлена как TODO. `PriceDropEvent` и producer аналитики отсутствуют.
Producer-настройки в analytics YAML не означают реализованную публикацию.
Примеры в стандартах `CLAUDE.md` и `.cursorrules` иллюстрируют оформление тестов.

`RawPriceProducer` ждёт результат отправки и пробрасывает ошибки валидации без изменения, остальные оборачивает в `PricePublishingException`.
При `InterruptedException` во время ожидания подтверждения producer восстанавливает interrupt flag
и сохраняет исключение как cause. Оркестратор завершает такой обход с `stopReason=INTERRUPTED`,
а не `KAFKA_FAILURE`: текущая публикация учитывается как `failed`, оставшиеся позиции — `notProcessed`.
При прерывании межигровой задержки результаты завершённых позиций сохраняются.
`PriceAnalysisService` объединяет запись товара и истории JPA-транзакцией.
Эти механизмы не подтверждают атомарность PostgreSQL commit и Kafka offset commit.
В исходниках нет прикладных outbox, дедупликации по событию, `@Version`, политики DLT/replay
или согласованной политики восстановления. Поведение стандартных Kafka retry/ack зависит
от библиотеки и окружения; сквозные гарантии exactly-once, отсутствия потерь и автоматического
восстановления здесь не заявляются. `auto-offset-reset: earliest` в analytics YAML не является
гарантией повторного чтения всех сообщений при каждом запуске.

## Планы — не реализовано

| Компонент / возможность | Основание и граница текущего кода |
| --- | --- |
| `PriceDropEvent`, публикация `price-drops` | TODO в `PriceAnalysisService`; отправителя и класса события нет |
| `notification-service`, Telegram / Email / Console | Архитектурный план; модуль, приложение и обработчики отсутствуют |
| Дедупликация по `eventId` | [FEAT-03](https://github.com/OlgaMoss/price-tracker/issues/14). Повтор старого сообщения после изменения состояния может создать новую запись |
| Все уникальные корректные наблюдения, `observedAt`/`processedAt`, защита от поздних и конкурентных обновлений | [FEAT-04](https://github.com/OlgaMoss/price-tracker/issues/16); текущие контракт и сервис этого не реализуют |

До FEAT-04 порядок обработки определяет актуальное состояние. Позднее сообщение может изменить
цену и переключить последовательность. Пропуск неизменного состояния не защищает от replay.

## Ограниченные HTTP retry Steam (FEAT-01)

`SteamHttpRetryExecutor` повторяет только HTTP-операцию, включая получение тела:
HTTP 429, 500, 502, 503, 504 и подтверждённые транспортные причины в цепочке:
`ConnectException` (включая refused), `UnknownHostException`, `EOFException`,
`HttpTimeoutException` (включая connect timeout), `SocketTimeoutException`,
а также `SocketException` с подтверждённым сообщением `Connection reset`.
TLS/certificate/hostname failures и неизвестные причины не повторяются.
`UnknownHostException` не отличает временный DNS-отказ от постоянного: применяется
тот же ограниченный budget. Ошибки URI, JSON, структуры и пустое тело не повторяются;
`success=false` остаётся штатным пропуском. JSON parsing, mapper и Kafka вне retry и lock.

Defaults `steam.parser.http`: connect-timeout `2s`, read-timeout `5s`.
Defaults `steam.parser.retry`: max-attempts `3` (включая первую), max-elapsed-time `30s`,
initial-backoff `1500ms`, multiplier `2`, max-backoff `6s`, jitter-factor `0.5`.
Backoff растёт экспоненциально до cap, jitter уменьшает его максимум на 50%,
но пауза не меньше initial-backoff. Budget включает lock, HTTP и паузы;
перед каждой попыткой резервируется полный read-timeout. Это не hard real-time deadline JVM/OS.

Для 429/503 учитывается Retry-After: целые секунды или HTTP-date. Отсутствующий,
некорректный заголовок, ноль и прошедшая дата используют локальный backoff как минимум.
Jitter и cap не сокращают корректную серверную паузу. Cooldown сохраняется даже
после последней попытки; новое ограничение не сокращает оставшееся время.
Операции одного executor сериализованы прерываемым ReentrantLock; ожидание lock
ограничено budget. Локальный cooldown не координирует другие JVM и теряется при рестарте.

Непомещающийся cooldown даёт `RATE_LIMITED`: если HTTP текущей позиции уже начат,
она failed; иначе она и все следующие остаются notProcessed. Завершённые результаты
сохраняются, сумма четырёх счётчиков равна размеру списка. Обычное исчерпание
attempts/budget остаётся локальной failed с продолжением. Interruption имеет приоритет,
сохраняет flag и cause. RunOnce возвращает 1; Scheduler остаётся работать и допускает
следующий запуск с сохранённым cooldown того же executor.

JDK transport запускается с `-Djdk.httpclient.redirects.retrylimit=1` (test и bootRun
parser-service; для JAR флаг передаётся до `-jar`). Свойство JVM-wide, включая другие
JDK HTTP clients и redirects; одна отправка подтверждена для EOF/reset на JDK 26.0.1,
но не гарантируется универсально для всех протоколов и механизмов восстановления.

Ограничение: timeout тела в JDK может выглядеть как `IOException: closed` без
`HttpTimeoutException`. Такая неоднозначная цепочка автоматически не повторяется,
пока нет отдельной подтверждённой временной причины. Произвольные IOException
не объявляются timeout. Тесты реального transport проверяют завершение чтения,
но не дают оснований расширять классификацию на все ошибки закрытого stream.
