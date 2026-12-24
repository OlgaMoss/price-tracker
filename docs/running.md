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
Compose берёт `POSTGRES_DB`, `SPRING_DATASOURCE_USERNAME` и `SPRING_DATASOURCE_PASSWORD`
из окружения или локального `.env` и хранит данные в volume `pgdata`.
Перед первым запуском проверьте содержимое целевой схемы и резервную копию. Существующий
volume может содержать старую Hibernate-схему. Перезапуск Compose не создаёт пустую БД.

## Rollout BUG-04

Порядок ниже сохраняет проверки BUG-04 и включает переход на FEAT-03. Сначала подготовьте PostgreSQL,
затем обновите все экземпляры analytics-service и только после проверки consumer включите parser-service v3.

| Исходная схема | Действия в согласованное окно |
| --- | --- |
| Пустая | При старте analytics-service [Flyway V1–V3](../analytics-service/src/main/resources/db/migration) создаёт таблицы, добавляет контекст предложения и маркеры до Hibernate `ddl-auto: validate`. Проверьте результат до первой публикации |
| Под управлением Flyway | Проверьте историю и резервную копию. Выполните шаги 1–2, сохраните снимки из шага 3, затем выполните шаги 5–10. Для V2 применяется только V3, повторный migrate пропускает применённые версии |
| Непустая без истории Flyway | Автоматический baseline отключён. Для старой Hibernate-схемы пройдите все шаги, включая preflight и явный baseline. При расхождении с V1 остановитесь |

Используйте один согласованный релиз миграций и один целевой schema/search_path. До преобразования V1
проверьте, что старые данные и legacy backlog действительно относятся к России и RUB. Старый JSON сам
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
5. **Применить недостающие миграции до V3.** Выполнить Flyway `migrate` и `validate` без запуска
   обработки сообщений. Следующие проверки backfill нужны только при переходе через V2.
   V2 транзакционна, с `lock_timeout=5s` и `statement_timeout=60s` на оператор. Проверить backfill
   `ru/RUB/NULL/1` у товаров и `RUB/NULL/1` у истории. Сверить со снимками из шага 3, включая PK,
   FK и identity. Проверить CHECK обеих таблиц, единственную составную уникальность
   `(external_id, country_code)` и отсутствие уникальности только по `external_id`.
   При сбое проверить откат V2 и историю Flyway. Ранее созданный baseline может остаться.
   При первом применении V3 создаётся пустая `processed_price_messages` без преобразования товаров
   и истории. Для перехода V2 → V3 сверить их со снимком перед V3. Уже обработанные до V3 записи
   не получают маркеров задним числом.
6. **Запустить совместимые consumer** с прежними topic и group. Проверить успешную миграцию до V3,
   запуск JPA с Hibernate validate, наличие таблицы маркеров и назначение всех partition.
   Убедиться, что все старые consumer выведены из группы. Оставить producer остановленными.
7. **Обработать остаток legacy/v2.** Для каждой partition подтвердить committed offset = E и неизменность
   конца журнала. Сверить результаты обработки с БД, проверить логи отказов, повторов и пропусков.
   Один offset не доказывает успешную запись. Kafka commit и транзакция БД раздельны, а неизменные
   наблюдения не создают историю. При необъяснённом расхождении остановиться.
8. **Включить только новый producer.** Проверить в `raw-prices` ключ `externalId:countryCode`,
   например `steam-220:ru`, и [контракт v3](architecture.md#контракт-и-идентичность-товара).
   Проверить `schemaVersion=3`, обязательный UUID `eventId` в формате 8-4-4-4-12, совпадение
   `countryCode` с HTTP `cc` и значение `currency` из Steam.
   `isFree` задан явно. Для платного нуля нужна валюта, для бесплатной игры допустим null.
9. **Сверить состояние.** Проверить две страны одной игры, валюты исторических строк и последовательности.
   Смена валюты или бесплатности увеличивает номер один раз. Переход legacy `null → false` тоже
   начинает новую последовательность. Убедиться, что на границах нет логов о снижении.
10. **Закрыть переходный период отдельно.** Зафиксировать границы, срок retention, владельцев
    архивов и всех источников replay. После удаления старых writers и исчерпания либо изоляции
    legacy-записей подтвердить отсутствие старого трафика за согласованное окно. Удаление
    legacy-совместимости требует отдельного релиза с тестом отказа старому формату.
    Текущий consumer принимает legacy без `schemaVersion`, `countryCode`, `currency`, `isFree`
    и `eventId` с контекстом `ru/RUB/null`. Для v2 сохраняются правила BUG-04. Оба формата
    запрещают даже `"eventId": null`. Неполный обязательный контекст и повреждённый UUID отклоняются.

## Проверка FEAT-03

Из корня проекта с JDK 26 и доступным Docker запустите тесты в изолированных контейнерах.
Они проверяют миграции, повторный запуск JPA и Kafka-публикацию через WireMock без рабочего Steam.

```bash
./gradlew :analytics-service:test --tests '*ProcessedPriceMessagesMigrationTest' \
  --tests '*ProductJpaPostgresIntegrationTest' --tests '*SteamPriceEndToEndTest' \
  --tests '*PriceRegistrationConcurrencyTest' --tests '*PriceRegistrationAdversarialTest'
```

Для локального Compose с запущенным PostgreSQL выполните проверки чтения в целевой схеме.
Подставлять пароль в команду не требуется.

```bash
docker compose exec -T postgres sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SHOW transaction_isolation;
SELECT version, description, success FROM flyway_schema_history ORDER BY installed_rank;
\d processed_price_messages
SELECT fingerprint_version, processed_at, event_id, original_topic, original_partition, original_offset
FROM processed_price_messages ORDER BY processed_at DESC LIMIT 5;
SQL
```

Проверьте успешную историю до V3 (для принятой V1 возможна запись baseline), обе уникальности
и CHECK согласно [V3](../analytics-service/src/main/resources/db/migration/V3__create_processed_price_messages.sql).
Базовый уровень — `READ COMMITTED`. SHOW отражает текущий сеанс psql. Отдельно проверьте отсутствие
переопределения изоляции у приложения. Проверка Hibernate распространяется на JPA-сущности,
поэтому структуру JDBC-таблицы маркеров проверяйте отдельно.

В локальном тестовом окружении запустите чтение до следующей публикации. Команда ждёт одну новую
запись до 30 секунд и не использует группу `analytics-group`. Для другого топика замените `raw-prices`.

```bash
docker compose exec -T kafka kafka-console-consumer --bootstrap-server kafka:29092 \
  --topic raw-prices --max-messages 1 --timeout-ms 30000 \
  --property print.key=true --property print.partition=true --property print.offset=true
```

Сверьте ключ и JSON с шагом 8. После обработки найдите маркер по этому UUID с `fingerprint_version=1`
и пустыми координатами. Для legacy/v2 сверяйте полную тройку и отсутствие UUID. Если публикаций
за время ожидания не было, повторите проверку во время следующего обхода. Не переносите сырой
payload и Kafka headers в общие журналы или отчёты.

## Повторная доставка и диагностика

- **EVENT.** Сохраните UUID и бизнес-содержимое готового DTO. Даже при новом offset такой повтор
  распознаётся по маркеру. Новый опрос или публикация с новым UUID создаёт новое наблюдение.
- **RECORD.** Для legacy/v2 безопасно повторно читать исходную запись с теми же topic, partition и offset.
  Публикация копии в другом topic или с новым offset создаёт новую идентичность. Произвольные headers
  её не восстанавливают. Явный replay с доверенными исходными координатами относится к FEAT-07.
- **Восстановление.** Сохраняйте исходные байты и заголовки. Повторная сериализация legacy может
  добавить явные null. Для репетиции используйте изолированные БД, topic и group, учитывайте границы
  partition, порядок внутри каждой partition и разделение эпох ключей. Не отправляйте архив в рабочий поток.
  При восстановлении согласуйте снимок БД, включая маркеры, с offsets. Возврат Hibernate update поверх
  мигрированной схемы небезопасен. Автоматического TTL нет, учитывайте рост таблицы и индексов.

| Признак | Проверка и действие |
| --- | --- |
| DUPLICATE | При совпадении идентичности и отпечатка обработка успешна. Повторной истории и изменения товара нет |
| Ошибка десериализации или `InvalidProductPriceMessageException` | Проверить формат, обязательные поля, UUID, UTF-16 и координаты. Запись отклонена до регистрации |
| `EventContentConflictException` | Постоянное нарушение контракта. Проверить, почему одну идентичность использовали для разных бизнес-данных |
| `UNSUPPORTED_FINGERPRINT_VERSION` | Найти `UnsupportedFingerprintVersionException` в цепочке причин. Сверить `getStoredVersion()`, `getSupportedVersions()` и `getIdentity()` с версиями развёрнутых consumer. Содержимое пока нельзя сравнить. После восстановления совместимости повторить проверку исходной записи |
| Ошибка PostgreSQL | Проверить причину, SQLSTATE и имя ограничения. При `23505` во время конкурентного создания Product после rollback возможна новая транзакция. При более строгой изоляции возможен `40001` с rollback. При потере ответа на commit исход неизвестен до проверки маркера |

Не удаляйте маркеры, не меняйте `fingerprint_version` и не подтверждайте offset вручную для обхода ошибки.
Автоматический retry, recovery при несовместимости deployment и политика offset относятся к FEAT-02.
До FEAT-04 поздние уникальные записи могут изменить цену и последовательность, а конкурентные обновления
могут потерять шаг `currencySequence`. Полноценного DLT replay пока нет.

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
