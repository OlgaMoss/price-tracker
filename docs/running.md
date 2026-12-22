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
Перед первым запуском проверьте содержимое целевой схемы и резервную копию. Существующий
volume может содержать старую Hibernate-схему. Перезапуск Compose не создаёт пустую БД.

## Rollout BUG-04

Это порядок действий для отдельного согласованного окна обслуживания. Для новой пустой схемы
analytics-service запускает [Flyway V1 и V2](../analytics-service/src/main/resources/db/migration)
до Hibernate `ddl-auto: validate`. V1 создаёт исходные таблицы, V2 добавляет контекст предложения.
Повторный запуск проверяет историю Flyway и пропускает применённые версии. Автоматический
baseline отключён. Запуск поверх непустой схемы без истории Flyway должен завершиться отказом.

Для перехода с Hibernate используйте один согласованный релиз миграций и один целевой schema/search_path.
Проверьте, что старые данные и backlog действительно относятся к России и RUB. Старый JSON сам
по себе этого не доказывает. При смешанном происхождении остановите переход до разбора данных.

1. **Остановить запись.** Отключить Scheduler, RunOnce, CronJob и других отправителей, дождаться
   завершения запросов и подтверждений публикаций. Штатно остановить старые consumer и остальных
   писателей БД. Исключить автоматический перезапуск, смену числа partition и истечение retention
   во время обслуживания.
2. **Зафиксировать границы.** Сохранить cluster, topic, group и для каждой partition её начало,
   committed offset группы и конечный offset E из Kafka Admin `listOffsets(latest)`.
   E указывает на следующую позицию, обрабатываются записи с offset < E. Повторно проверить стабильность E.
   При потерянном диапазоне, отсутствующем неожиданно offset или неизвестной группе остановиться.
   Не сбрасывать группу в earliest. Смена ключа может перенести игру в другую partition.
3. **Backup и preflight.** Сделать согласованную резервную копию и проверить восстановление в изоляции.
   Сохранить снимки ID, сумм, timestamps, связей и состояния identity. Сопоставить каталоги с
   [V1](../analytics-service/src/main/resources/db/migration/V1__initial_price_schema.sql).
   Под блокировкой в согласованное окно выполнить [beforeBaseline.sql](../analytics-service/src/main/resources/db/migration/beforeBaseline.sql)
   отдельной проверкой внутри `BEGIN` и `ROLLBACK` с остановкой на первой ошибке. Скрипт проверяет
   `pg_attribute`, `pg_constraint`, `pg_index`, `pg_depend` и `pg_sequence`, включая внешние зависимости.
   Это проверка с ACCESS EXCLUSIVE. Расхождения схемы, неожиданные зависимости или таймаут требуют
   остановки и отдельного разбора. Не использовать CASCADE.
4. **Явный baseline.** Только для доказанной V1 без истории Flyway выполнить отдельную команду
   Flyway `baseline` с `baselineVersion=1`, проверенной целевой схемой и каталогом миграций релиза,
   включая callback и файлы `.conf`. Callback повторит проверку. Для пустой или уже управляемой
   Flyway схемы этот шаг пропускается. Не включать `baselineOnMigrate`.
5. **Применить V2.** Выполнить Flyway `migrate` и `validate` без запуска обработки сообщений.
   V2 транзакционна, с `lock_timeout=5s` и `statement_timeout=60s` на оператор. Проверить backfill
   `ru/RUB/NULL/1` у товаров и `RUB/NULL/1` у истории. Сверить со снимками из шага 3, включая PK,
   FK и identity. Проверить CHECK обеих таблиц, единственную составную уникальность
   `(external_id, country_code)` и отсутствие уникальности только по `external_id`.
   При сбое проверить откат V2 и историю Flyway. Ранее созданный baseline может остаться.
6. **Запустить совместимый consumer** с прежними topic и group. Убедиться, что Hibernate validate
   прошёл и все partition назначены. Оставить producer остановленными.
7. **Обработать legacy backlog.** Для каждой partition подтвердить committed offset = E и неизменность
   конца журнала. Сверить результаты обработки с БД, проверить логи отказов, повторов и пропусков.
   Один offset не доказывает успешную запись. Kafka commit и транзакция БД раздельны, а неизменные
   наблюдения не создают историю. При необъяснённом расхождении остановиться.
8. **Включить только новый producer.** Проверить в `raw-prices` ключ `externalId:countryCode`,
   например `steam-220:ru`, и [контракт v2](architecture.md#контракт-и-идентичность-товара).
   `schemaVersion=2`, `countryCode` совпадает с HTTP `cc`, `currency` приходит от Steam,
   `isFree` задан явно. Для платного нуля нужна валюта, для бесплатной игры допустим null.
9. **Сверить состояние.** Проверить две страны одной игры, валюты исторических строк и последовательности.
   Смена валюты или бесплатности увеличивает номер один раз. Переход legacy `null → false` тоже
   начинает новую последовательность. Убедиться, что на границах нет логов о снижении.
10. **Закрыть переходный период отдельно.** Зафиксировать границы, срок retention, владельцев
    архивов и всех источников replay. После удаления старых writers и исчерпания либо изоляции
    legacy-записей подтвердить отсутствие старого трафика за согласованное окно. Удаление
    legacy-совместимости требует отдельного релиза с тестом отказа старому формату.
    Текущий consumer продолжает принимать JSON без всех четырёх новых полей как `ru/RUB/null`.
    Частичные сообщения и явные null вместо обязательных полей отклоняются.

До FEAT-03 нет дедупликации по событию, до FEAT-04 поздние записи могут переключить актуальную
последовательность. Не воспроизводить старые ключи в рабочий поток поверх v2. Для replay
использовать отдельные topic, group и восстановленную изолированную БД, сохранять границы
partition, порядок внутри каждой partition и разделение эпох старого и нового ключа.
Простая сериализация legacy через новый DTO может добавить поля со значением null и изменить
классификацию. Сохранять исходные байты и заголовки. При необходимости восстановления после
начала записи v2 остановить обработку и согласовать восстановление БД вместе с offsets.
Возврат старого приложения с Hibernate update поверх V2 небезопасен.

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
