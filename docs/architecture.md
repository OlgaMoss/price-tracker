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
| Публикация | [RawPriceProducer.publish](../parser-service/src/main/java/io/github/solar/parser/kafka/RawPriceProducer.java) вызывает `KafkaTemplate.send(...).get()`. Ключ — `externalId`, топик из `steam.parser.kafka-topic`, по умолчанию `raw-prices` |
| Потребление | [ProductPriceConsumer.listenProductPrices](../analytics-service/src/main/java/io/github/solar/analytics/kafka/ProductPriceConsumer.java) слушает топик из `analytics.kafka.raw-prices-topic` (по умолчанию `raw-prices`) в группе из `spring.kafka.consumer.group-id` (по умолчанию `analytics-group`); вызывает `PriceAnalysisService`, оборачивает ошибки в `KafkaMessageProcessingException` |
| Хранение | [PriceAnalysisService.analyzePrice](../analytics-service/src/main/java/io/github/solar/analytics/service/PriceAnalysisService.java) имеет `@Transactional`. [ProductRepository](../analytics-service/src/main/java/io/github/solar/analytics/repository/ProductRepository.java) ищет по `externalId`; [PriceHistoryRepository](../analytics-service/src/main/java/io/github/solar/analytics/repository/PriceHistoryRepository.java) сохраняет историю |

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
содержит только `externalId`, `title`, `price` (`BigDecimal`), `url`.
JSON producer/consumer настроены в [parser application.yaml](../parser-service/src/main/resources/application.yaml)
и [analytics application.yaml](../analytics-service/src/main/resources/application.yaml).

Страна задаётся в HTTP-запросе, но не передаётся в Kafka и не хранится в БД.
Поле `currency` есть в [SteamPriceOverview](../parser-service/src/main/java/io/github/solar/parser/dto/SteamPriceOverview.java),
но маппер его игнорирует. Контракт не содержит явной бесплатности, `eventId` или времени наблюдения.
[SteamAppData](../parser-service/src/main/java/io/github/solar/parser/dto/SteamAppData.java) использует
`Boolean` для бесплатности, а `SteamPriceOverview` — `Integer` для конечной цены:
отсутствие этих полей различается с явными false и нулём. Маппер отклоняет отсутствие денежной цены,
если нет явного `is_free=true`. Полной проверки наблюдения, включая валюту и идентичность ответа, нет.

[Product](../analytics-service/src/main/java/io/github/solar/analytics/entity/Product.java)
имеет уникальный `external_id`, построенный только по игре. Поэтому наблюдения одной игры
из разных стран не изолированы и могут обновлять одну запись. Нельзя считать сохранённые
суммы универсально рублёвыми: код масштабирует число на два знака, не сохраняя валюту.
Комментарий про рубли в `SteamPriceMapper` не отражает это ограничение.

## Текущее состояние и история цен

Правила задаёт [PriceAnalysisService](../analytics-service/src/main/java/io/github/solar/analytics/service/PriceAnalysisService.java):

| Случай | Товар | История |
| --- | --- | --- |
| Первое значение | Создание через `ProductMapper` | Первая запись |
| Уменьшение | Новая цена и `updatedAt`; лог о снижении | Новая запись |
| Увеличение | Новая цена и `updatedAt` | Новая запись |
| Численно равная цена | Без обновления | Без записи |

Сравнение выполняется через `BigDecimal.compareTo` с `Product.currentPrice`,
а не с историческим минимумом. Разница масштаба числа не считается изменением.
Название и URL существующего товара при обработке сообщения не обновляются.

[ProductMapper.toNewProduct](../analytics-service/src/main/java/io/github/solar/analytics/mapper/ProductMapper.java)
и сервис используют `LocalDateTime.now()`. `updatedAt` отражает создание/изменение при обработке,
а `checkedAt` истории — момент формирования исторической записи в аналитике.
Это не время наблюдения Steam; явная UTC-семантика не задана.

[Product](../analytics-service/src/main/java/io/github/solar/analytics/entity/Product.java)
соответствует `products`, а [PriceHistory](../analytics-service/src/main/java/io/github/solar/analytics/entity/PriceHistory.java)
— `price_history`: ID, ссылка на товар, цена и `checkedAt`. Обе цены имеют precision 10, scale 2.
История индексирована по `product_id`; валюта и страна отсутствуют в обеих сущностях.
Схема управляется `ddl-auto: update` в analytics YAML; версионированных миграций в репозитории нет.

Это история первого значения и изменений, а не всех уникальных наблюдений.
Пропуск равной цены не является дедупликацией событий. Позднее сообщение может изменить
актуальную цену; повтор старого сообщения после изменения может создать новую запись.
Четыре основных сценария отражены в [PriceAnalysisServiceTest](../analytics-service/src/test/java/io/github/solar/analytics/service/PriceAnalysisServiceTest.java);
наличие тестов не означает, что они запускались при подготовке документации.

## Снижения и границы надёжности

В `PriceAnalysisService.updateExistingProduct` снижение только логируется; публикация
в `price-drops` оставлена как TODO. `PriceDropEvent` и producer аналитики отсутствуют.
Producer-настройки в analytics YAML не означают реализованную публикацию.
Существующие JavaDoc про расчёт дельты и отчёты не подтверждают наличие таких функций.
Примеры в стандартах `CLAUDE.md` и `.cursorrules` иллюстрируют оформление тестов.

`RawPriceProducer` ждёт результат отправки и оборачивает ошибки в `PricePublishingException`.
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
| Страна, валюта и явная бесплатность в контракте/БД | [BUG-04](https://github.com/OlgaMoss/price-tracker/issues/12); текущие DTO и сущности этих атрибутов не сохраняют |
| Все уникальные корректные наблюдения, `observedAt`/`processedAt`, защита от поздних и конкурентных обновлений | [FEAT-04](https://github.com/OlgaMoss/price-tracker/issues/16); текущие контракт и сервис этого не реализуют |

BUG-04 и FEAT-04 не блокируют описание текущего состояния. После их реализации документация
обновляется вместе с соответствующими PR. В частности, только после FEAT-04 можно описывать
историю всех уникальных корректных наблюдений, включая неизменные, поздние и конфликтующие.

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
