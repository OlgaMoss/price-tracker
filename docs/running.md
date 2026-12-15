# Режимы запуска и инфраструктура

Описание основано на исходниках; команды запуска при подготовке документации не выполнялись.
[Архитектура и ограничения](architecture.md) описаны отдельно.

## Выбор режима parser-service

[ParserServiceApplication](../parser-service/src/main/java/io/github/solar/parser/ParserServiceApplication.java)
включает scheduling. Условия создания бинов выбирают один из двух режимов:

| Режим | Условие | Поведение и источник |
| --- | --- | --- |
| Scheduler | `steam.parser.run-once=false` либо свойство отсутствует | [SteamPriceParserScheduler](../parser-service/src/main/java/io/github/solar/parser/scheduler/SteamPriceParserScheduler.java): вызов `parseAndPublishAll()` по `steam.parser.schedule-cron` |
| RunOnce | `steam.parser.run-once=true` | [RunOnceParserRunner](../parser-service/src/main/java/io/github/solar/parser/runner/RunOnceParserRunner.java): один обход при старте через `ApplicationRunner`; затем `SpringApplication.exit` и `System.exit` с кодом по результату обхода |

В обоих режимах используется [SteamPriceParsingService](../parser-service/src/main/java/io/github/solar/parser/service/SteamPriceParsingService.java).
Сервис формирует и журналирует `ParsingResult`: штатное отсутствие данных учитывается как `skipped`,
локальные ошибки Steam — как `failed` с продолжением обхода. Ошибка Kafka, прерывание или неожиданная
ошибка останавливают обход с отдельной причиной; оставшиеся позиции учитываются как `notProcessed`.
Успешно подтверждённые публикации учитываются как `published`; сумма четырёх счётчиков равна размеру
исходного списка. Подробная [классификация ошибок и stopReason](architecture.md#результат-обхода-и-ошибки)
описана в архитектуре.
RunOnce использует результат для выбора exit code: `0` только при `stopReason=COMPLETED` и `failed=0`,
включая только пропуски и пустой список; иначе `1`. Счётчики повторно в RunOnce не журналируются.
При управляемом прерывании interrupt flag временно снимается для закрытия Spring-контекста
и восстанавливается перед `System.exit`.
Отдельной логики продолжения с последней позиции или сохранения прогресса нет.
Повторный запуск начинает обход заново с независимыми счётчиками.
Scheduler после локальных ошибок Steam и окончательного отказа Kafka ожидает следующий запуск
по прежнему расписанию, не завершая процесс. Каждый вызов создаёт новый `ParsingResult`;
ошибки и счётчики предыдущего обхода не переносятся. Прерывание текущего обхода сохраняет interrupt flag.

## Настройки по умолчанию

Источники: [SteamParserProperties](../parser-service/src/main/java/io/github/solar/parser/config/SteamParserProperties.java),
[parser application.yaml](../parser-service/src/main/resources/application.yaml),
[analytics application.yaml](../analytics-service/src/main/resources/application.yaml).

| Настройка | Значение |
| --- | --- |
| `steam.parser.run-once` | `false` |
| `steam.parser.schedule-cron` | `0 */15 * * * *` — каждые 15 минут |
| `steam.parser.country-code` | `ru` — страна HTTP-запроса |
| `steam.parser.api-base-url` | `https://store.steampowered.com/api/appdetails` |
| `steam.parser.kafka-topic` | `raw-prices` |
| `steam.parser.request-delay-ms` | `1500` между запросами |
| `steam.parser.app-ids` | В YAML: `220,570,730,1091500,1245620,1174180`; в классе исходно пустой список |
| `spring.kafka.bootstrap-servers` | `localhost:9092` в обоих сервисах |
| Порт parser | `8082` |
| Подключение PostgreSQL в analytics | Обязательные переменные `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD` |
| Порт в YAML analytics | `8081`; наличие настройки не подтверждает HTTP API |

Consumer [ProductPriceConsumer](../analytics-service/src/main/java/io/github/solar/analytics/kafka/ProductPriceConsumer.java)
использует `analytics.kafka.raw-prices-topic` для входного топика (по умолчанию
`raw-prices`) и `spring.kafka.consumer.group-id` для consumer group (по умолчанию
`analytics-group`). Изменение топика только в parser не перенастраивает consumer
автоматически.

## JVM-настройка HTTP transport parser-service

Для JDK HTTP client требуется startup-аргумент `-Djdk.httpclient.redirects.retrylimit=1`.
В [parser-service/build.gradle](../parser-service/build.gradle) он задан через `jvmArgs`
отдельно для `test` (дочерняя JVM Gradle test worker) и `bootRun` (JVM приложения).
Настройки других модулей и Gradle daemon не изменяются. CI при запуске стандартных
Gradle test tasks получает ту же настройку без глобального `JAVA_TOOL_OPTIONS`.
Передача `-D` только Gradle daemon не заменяет аргумент тестового worker.

При запуске JAR передайте флаг до `-jar`:

```bash
java -Djdk.httpclient.redirects.retrylimit=1 -jar parser-service/build/libs/parser-service-0.0.1-SNAPSHOT.jar
```

Настройка действует на все JDK HTTP clients внутри данной JVM, включая ограничения
попыток при redirects, и не является отдельным параметром Steam-клиента.
Не устанавливайте её поздним `System.setProperty()`: она должна присутствовать
при старте процесса до инициализации HTTP client. `disableRetryConnect=true` не требуется.

На OpenJDK 26.0.1 проверены одна сетевая HTTP-отправка при EOF/reset и сохранение
прикладных повторов 429/503. Это не универсальная гарантия одной отправки для всех
версий JDK, протоколов, authentication и вариантов восстановления соединения.
При смене JDK повторите транспортные тесты. Прикладной retry budget и число попыток
Steam остаются самостоятельными ограничениями; JVM-флаг их не заменяет.

## Локальная инфраструктура

[docker-compose.yml](../docker-compose.yml) описывает только PostgreSQL 15-alpine,
ZooKeeper и Kafka (Confluent 7.3.0). PostgreSQL опубликован на `5433`, Kafka — на `9092`.
Java-сервисы запускаются на хосте. Инструкция для Compose и analytics-service есть
в [README](../README.md#локальный-запуск-analytics-service).
Compose берёт локальные параметры PostgreSQL из `.env` и хранит данные в volume `pgdata`.
Analytics использует `ddl-auto: update`; это не описывает процедуру миграции или восстановления данных.

## Kubernetes RunOnce

[parser-cronjob.yaml](../k8s/parser-cronjob.yaml) задаёт:

- Расписание `*/15 * * * *`, `concurrencyPolicy: Forbid` и `restartPolicy: OnFailure`.
- Образ `parser-service:latest` с `imagePullPolicy: IfNotPresent`.
- `STEAM_PARSER_RUN_ONCE=true` и `SPRING_MAIN_WEB_APPLICATION_TYPE=none`.
- Подключение [parser-configmap.yaml](../k8s/parser-configmap.yaml) и [parser-secret.yaml](../k8s/parser-secret.yaml) через `envFrom`.
- Requests/limits CPU и памяти; хранение трёх успешных и трёх неуспешных Jobs.

`Forbid` относится к данному CronJob и не исключает другие экземпляры парсера.
`OnFailure` не гарантирует успешную доставку, отсутствие повторов или восстановление прогресса.

## Непроверенные предпосылки окружения

- ConfigMap задаёт `kafka:9092`, а Compose рекламирует внутренний listener `kafka:29092`.
  Это разные описания окружений; правильный адрес K8s требует отдельного Kafka Service.
- В репозитории нет Dockerfile, развёртываний analytics/Kafka/PostgreSQL для K8s
  и подтверждения доступности образа `parser-service:latest`.
- Secret содержит шаблон `KAFKA_SASL_PASSWORD`, но подключение SASL в parser YAML не настроено.
  Наличие Secret не подтверждает аутентификацию Kafka.
- Доступность Steam, Kafka, БД и реальное выполнение обоих режимов не проверялись запуском.

Эти ограничения документируют текущие файлы; изменение инфраструктуры не входит в DOC-01.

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
