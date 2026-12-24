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
    Analysis -->|JDBC + JPA| DB[("PostgreSQL: processed_price_messages, products, price_history")]
```

| Этап | Реализация и подтверждение |
| --- | --- |
| HTTP-запрос | [SteamApiClient.fetchAppDetails](../parser-service/src/main/java/io/github/solar/parser/client/SteamApiClient.java): GET `appdetails` с `appids`, `cc` (страна) и `l=russian`. [ParserBeanConfig](../parser-service/src/main/java/io/github/solar/parser/config/ParserBeanConfig.java) создаёт `RestClient` и `ObjectMapper` |
| Обход | [SteamPriceParsingService.parseAndPublishAll](../parser-service/src/main/java/io/github/solar/parser/service/SteamPriceParsingService.java) последовательно обходит снимок настроенных `appIds`, выдерживает задержку между запросами и возвращает `ParsingResult`. Локальная ошибка игры не блокирует следующую; условия остановки описаны ниже |
| Маппинг | [SteamPriceMapper.toProductPriceMessage](../parser-service/src/main/java/io/github/solar/parser/mapper/SteamPriceMapper.java) создаёт `steam-{appId}`, название, цену и URL магазина. При `is_free=true` цена `0.00`; отсутствие денежной цены без явной бесплатности вызывает `IncompleteSteamPriceException` и учитывается сервисом как `failed`. Иначе используется `BigDecimal.valueOf(finalPrice, 2)` |
| Публикация | [RawPriceProducer.publish](../parser-service/src/main/java/io/github/solar/parser/kafka/RawPriceProducer.java) вызывает `KafkaTemplate.send(...).get()`. Ключ — `externalId:countryCode`, топик из `steam.parser.kafka-topic`, по умолчанию `raw-prices` |
| Потребление | [ProductPriceConsumer.listenProductPrices](../analytics-service/src/main/java/io/github/solar/analytics/kafka/ProductPriceConsumer.java) слушает топик из `analytics.kafka.raw-prices-topic` (по умолчанию `raw-prices`) в группе из `spring.kafka.consumer.group-id` (по умолчанию `analytics-group`); передаёт фактические координаты в `PriceAnalysisService`. Ошибки валидации и конфликта содержимого пробрасывает напрямую, для остальных сохраняет причину в `KafkaMessageProcessingException` |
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
HTTP retry реализован в `SteamHttpRetryExecutor`. Parser не сохраняет прогресс обхода между запусками.

## Контракт и идентичность товара

[ProductPriceMessage](../common/src/main/java/io/github/solar/common/dto/ProductPriceMessage.java)
передаётся как JSON. Parser публикует schema v3 с прежним ключом `externalId:countryCode`.
Пример для ключа `steam-220:ru` в `raw-prices` совпадает с FP-01 из
[эталонов v1](../analytics-service/src/test/resources/fingerprint-v1.tsv).

```json
{
  "externalId": "steam-220",
  "countryCode": "ru",
  "price": 12.34,
  "currency": "RUB",
  "isFree": false,
  "title": "Game",
  "url": "https://example.org/220",
  "schemaVersion": 3,
  "eventId": "b59c035d-a54d-44cc-bf30-70acd86be832"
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
- Для v3 обязателен строковый `eventId` в формате UUID (8-4-4-4-12 шестнадцатеричных цифр, оба регистра).
  Отсутствие, `null`, сокращённый или повреждённый UUID исключают обработку. Перехода на координаты нет.
- В v2 действует контекст [BUG-04](https://github.com/OlgaMoss/price-tracker/issues/12)
  с теми же правилами страны, валюты и бесплатности. В v2 и legacy любое присутствие `eventId`,
  включая явный JSON `null`, запрещено.
- Для legacy должны отсутствовать все пять полей `schemaVersion`, `countryCode`, `currency`, `isFree`, `eventId`.
  Jackson различает отсутствие поля и явный `null`.
  [Валидатор](../analytics-service/src/main/java/io/github/solar/analytics/validation/ProductPriceMessageValidator.java)
  возвращает `PriceContext(ru, RUB, null)` без изменения DTO. Неизвестная версия и неполный обязательный
  контекст не получают legacy defaults. Старые бизнес-поля также проходят проверку.

## Идентичность наблюдения и повторная доставка

В [FEAT-03](https://github.com/OlgaMoss/price-tracker/issues/14) единица дедупликации — одно наблюдение.
После успешного HTTP-запроса `SteamPriceMapper` один раз создаёт UUID при формировании корректного DTO.
HTTP retry предшествует маппингу. `RawPriceProducer` отправляет готовое сообщение без замены UUID.
При технической повторной отправке, в том числе после восстановления сохранённого DTO, нужно оставить
исходный UUID. Parser не хранит очередь неотправленных DTO. Следующий опрос Steam, включая новый обход
после рестарта parser, получает новый UUID даже при той же цене.

| Формат | [ObservationIdentity](../analytics-service/src/main/java/io/github/solar/analytics/service/ObservationIdentity.java) | Граница защиты |
| --- | --- | --- |
| v3 | `EVENT(eventId)` | Смена ключа, топика или offset сохраняет идентичность. Публикация с новым UUID создаёт независимое наблюдение |
| Legacy и v2 | `RECORD(originalTopic, originalPartition, originalOffset)` | Повторное чтение исходной записи сохраняет идентичность. Другой топик, раздел или offset дают новую тройку |

Kafka key маршрутизирует предложение и не участвует в идентичности. При обычной доставке listener берёт
координаты из `ConsumerRecord`. Произвольные headers, включая DLT headers, и поля payload их не заменяют.
Для явного replay без UUID нужны полные доверенные исходные координаты. Подставлять вместо них координаты
копии нельзя. Без исходной тройки такой replay следует отклонить. Доверенный путь replay ещё не реализован.

### Fingerprint v1

[PriceFingerprint](../analytics-service/src/main/java/io/github/solar/analytics/service/PriceFingerprint.java)
считает SHA-256 по семи полям в порядке `externalId`, `countryCode`, `price`, `currency`, `isFree`, `title`, `url`.
Страна, валюта и бесплатность берутся из проверенного контекста. До регистрации и вычисления отпечатка
валидатор отклоняет непарные суррогаты UTF-16 в `externalId`, `title` и `url`, сохраняя допустимые пары и `?`.

Перед каждым значением записывается знаковая четырёхбайтовая длина в байтах UTF-8 (big-endian),
затем сами байты. Для `null` записывается только длина −1, для пустой строки — 0.
Цена кодируется как `setScale(2, UNNECESSARY).toPlainString()`, без округления. Boolean задаётся
строками `true` или `false`. Регистр, пробелы и Unicode сохраняются. В отпечаток не входят `eventId`,
`schemaVersion`, дополнительные поля JSON, ключ, координаты, headers и время обработки.

Для всех трёх форматов действует `fingerprint_version=1` независимо от версии Kafka schema.
Кодирование и 17 эталонов v1 неизменны. Существующие маркеры не переводятся на новую версию автоматически.

### Регистрация в PostgreSQL

[Flyway V3](../analytics-service/src/main/resources/db/migration/V3__create_processed_price_messages.sql)
создаёт `processed_price_messages`. CHECK допускает ровно одну форму идентичности — UUID `event_id`
либо полную тройку с непустым `original_topic` и неотрицательными `original_partition`, `original_offset`.
Для каждой формы есть отдельное UNIQUE. Обязательны `fingerprint` (bytea, CHECK на 32 байта),
`fingerprint_version` и `processed_at` (timestamptz, время регистрации по часам БД). TTL и автоочистки нет.

1. Публичный `analyzePrice` валидирует вход и определяет идентичность.
   [Регистратор](../analytics-service/src/main/java/io/github/solar/analytics/service/PriceObservationRegistry.java)
   в той же физической транзакции PostgreSQL выполняет через JDBC `INSERT ... ON CONFLICT ... DO NOTHING`
   с точной целью конфликта для EVENT или RECORD.
2. При вставке JPA применяет правила товара и истории. Маркер фиксируется даже при неизменной цене
   без новой истории. Rollback отменяет новый маркер и все изменения. Повтор возможен в новой транзакции.
3. При конкуренции за одну идентичность вставка ждёт исхода первой транзакции. После её rollback вставка
   может пройти. После commit отдельный SELECT при **READ COMMITTED** видит сохранённый маркер.
   Проверка версии предшествует сравнению отпечатков.

| Результат | Поведение |
| --- | --- |
| Совпадают идентичность и fingerprint v1 | Успешный DUPLICATE без повторного применения правил и изменений маркера, товара или истории, даже после рестарта consumer и промежуточных событий |
| Та же идентичность, другой отпечаток v1 | `EventContentConflictException` — постоянный конфликт содержимого |
| Неизвестный алгоритм | `UnsupportedFingerprintVersionException` — возможная несовместимость deployment. Сравнение по другой версии исключено, маркер сохраняется |
| Ошибка PostgreSQL или отсутствие ожидаемого маркера | Обработка завершается ошибкой с сохранением причины. При неизвестном исходе commit повторная доставка проверит фактически сохранённый маркер |

Базовый поддерживаемый уровень — **READ COMMITTED**. При REPEATABLE READ и SERIALIZABLE возможен
SQLSTATE `40001`. Транзакция откатывается, ошибка передаётся вызывающему коду. Собственного SQL retry нет.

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
| Все три значения совпали | Сохранить маркер нового наблюдения без новой истории. Масштаб BigDecimal не влияет на численное равенство |

Снижение логируется только при уменьшении цены внутри одной последовательности с одинаковой
известной валютой и явным `isFree=false` с обеих сторон.
Для платных наблюдений 100 → 80 RUB, 5 → 4 USD, 70 RUB номера равны 1, 1, 2, 2, 3.
Снижения возникают только при 100 → 80 и 5 → 4. Переходы `false → true`, `true → false`
и `null → false` начинают новую последовательность. Для legacy бесплатность неизвестна при любой сумме.

Название и URL при обновлении сохраняются. `updatedAt` и `checkedAt` формируются через
`LocalDateTime.now()` во время обработки. Время наблюдения Steam и явная UTC-семантика отсутствуют.
Данные принадлежат analytics-service. [Flyway](../analytics-service/src/main/resources/db/migration)
создаёт исходную схему V1, добавляет контекст предложения в V2 и маркеры в V3 до проверки Hibernate
`ddl-auto: validate`. Для старой Hibernate-схемы без истории Flyway нужен
[отдельный preflight и явный baseline](running.md#rollout-bug-04).
Сквозной [тест](../analytics-service/src/test/java/io/github/solar/analytics/kafka/SteamPriceEndToEndTest.java)
использует WireMock, Kafka и PostgreSQL.

## Снижения и границы надёжности

В `PriceAnalysisService.updateExistingProduct` снижение только логируется; публикация
в `price-drops` оставлена как TODO. `PriceDropEvent` и producer аналитики отсутствуют.
Producer-настройки в analytics YAML не означают реализованную публикацию.
Примеры в стандартах `CLAUDE.md` и `.cursorrules` иллюстрируют оформление тестов.

`RawPriceProducer` ждёт подтверждения отправки и оборачивает ошибки в `PricePublishingException`.
При `InterruptedException` во время ожидания подтверждения producer восстанавливает interrupt flag
и сохраняет исключение как cause. Оркестратор завершает такой обход с `stopReason=INTERRUPTED`,
а не `KAFKA_FAILURE`: текущая публикация учитывается как `failed`, оставшиеся позиции — `notProcessed`.
При прерывании межигровой задержки результаты завершённых позиций сохраняются.
PostgreSQL commit и Kafka offset commit раздельны. При повторной доставке после сбоя между ними
защиту обеспечивает сохранённый маркер. Сквозная гарантия exactly-once и автоматическое восстановление
не заявлены. `auto-offset-reset: earliest` не гарантирует перечитывание всех записей при запуске.

Разные наблюдения одного предложения могут конкурировать. При одновременном создании Product
проигравшая транзакция может получить `23505` и откатиться целиком. При параллельной смене валюты
два обработчика могут прочитать один исходный номер и оба увеличить его до одного и того же значения.
Например, два перехода из RUB/1 дают USD/2 и EUR/2. Возможна потеря шага `currencySequence`
даже при наличии обоих маркеров. Эти ограничения воспроизводит
[PriceRegistrationAdversarialTest](../analytics-service/src/test/java/io/github/solar/analytics/service/PriceRegistrationAdversarialTest.java).

## Планы — не реализовано

| Компонент / возможность | Основание и граница текущего кода |
| --- | --- |
| `PriceDropEvent`, публикация `price-drops` | TODO в `PriceAnalysisService`; отправителя и класса события нет |
| `notification-service`, Telegram / Email / Console | Архитектурный план; модуль, приложение и обработчики отсутствуют |
| [FEAT-02](https://github.com/OlgaMoss/price-tracker/issues/15) | Retry в новой транзакции, recovery при несовместимости алгоритма и инфраструктурных сбоях, управление Kafka offset |
| [FEAT-04](https://github.com/OlgaMoss/price-tracker/issues/16) | Порядок по `observedAt`, `@Version`, конкурентное создание и обновление Product и `currencySequence`, история всех уникальных корректных наблюдений и время обработки, schema v4 и отдельный fingerprint v2 |
| FEAT-05 | Outbox-запись в общей транзакции с маркером, товаром и историей |
| [FEAT-07](https://github.com/OlgaMoss/price-tracker/issues/18) | DLT, сохранение и доверенное извлечение исходной идентичности, явный replay |

До FEAT-04 позднее уникальное наблюдение может изменить текущую цену и переключить последовательность.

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
