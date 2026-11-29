# tasks

`tasks` — внутренний сервис Overmindv для создания, публикации и решения IT-задач. Он поддерживает `single_choice`, `multiple_choice` и асинхронную проверку `programming`-задач через Kafka, неизменяемые версии условий и историю пользовательских решений.

## Возможности

- административный CRUD тестов с soft delete;
- lifecycle `draft -> published -> archived -> draft`;
- новая неизменяемая версия при каждом обновлении;
- проверка ответа по версии, которую видел пользователь;
- идемпотентные отправки и история результатов;
- загрузка одного UTF-8 файла решения на Python или Go;
- transactional outbox для отправки запуска и inbox для дедупликации результата sandbox;
- необязательная связь версии с `topic_id` из `entities`;
- очередь собранных кандидатов с optimistic locking, approve/reject и неизменяемой атрибуцией источника;
- защищённый bearer token'ом batch ingestion API для `task-hunter`;
- внутренний HTTP/JSON API без GraphQL и выполнения пользовательского кода внутри `tasks`.

Правильные варианты доступны только административному API и пользователю после сохранения решения. `tasks` не хранит профили пользователей и не обращается к БД других сервисов.

Для `programming` options всегда пусты, а choice submission возвращает `TASK_TYPE_NOT_SUBMITTABLE`. Условие, теги, открытые тесты из `examples`, ограничения и источник хранятся на уровне неизменяемой версии. Файловый submit доступен отдельно по `POST /v1/tasks/{id}/code-submissions`.

`tasks` не запускает пользовательский код. Он публикует `code_execution.requested` в `code-execution.requests.v1`, принимает `code_execution.completed` из `code-execution.results.v1` и отдаёт состояние через polling HTTP API. Реализация `sandbox` находится вне этого репозитория и этой задачи.

## Локальный запуск

Требуются Go 1.26.1, PostgreSQL 17+ и Kafka, доступная по адресу из `KAFKA_BOOTSTRAP_SERVERS`.

```bash
# 1) один раз: конфигурация из .env.example
cp .env.example .env

# 2) убедитесь, что PostgreSQL запущен и БД tasks создана
#    (как создать БД — см. docs/development.md)

# 3) миграции + запуск сервиса одной командой
make dev
```

Значения из `.env` подхватываются `make` автоматически. `make dev` сначала применяет миграции, затем запускает сервис; раздельный вариант — `make migrate-up` и `make run`. Проверка готовности PostgreSQL и Kafka доступна по `GET /ready`, liveness — по `GET /health`.

## Проверки

```bash
make test
go vet ./...
make lint
make ctest COMPONENT_TEST_DSN='postgres://postgres:postgres@localhost:5432/tasks_test?sslmode=disable'
docker build -t tasks:local .
```

`make ctest` требует отдельную БД с именем, оканчивающимся на `_test`, и явный
`COMPONENT_TEST_DSN`. Команда применяет миграции и запускает компонентные тесты.

## Разработка

Пошаговый гайд «как добавить новый HTTP-эндпоинт» и детали локального запуска: [`docs/development.md`](docs/development.md).

## Контракты

Публикация требует активную тему из `TASKS_ENTITIES_URL`. Для programming также
нужны атрибуция источника, immutable suite и успешный редакционный запуск
текущей версии. Одобрение кандидата создаёт черновик. Изменение опубликованной
задачи возвращает её в черновик. Порядок работы администратора, API и rollout:
[редакционные проверки OVM-252](docs/changes/OVM-252.md).

- HTTP API: [`api/openapi.yaml`](api/openapi.yaml);
- Kafka request/result JSON Schema: каталог [`api/events`](api/events);
- архитектура: [`docs/architecture.md`](docs/architecture.md);
- диагностика запусков: [`docs/execution-operations.md`](docs/execution-operations.md);
- будущие изменения связанных сервисов: каталог [`docs/integrations`](docs/integrations).

Административные и пользовательские методы доверяют заголовкам `X-User-ID` и `X-User-Roles`, которые может выставлять только `api-gateway` во внутренней сети.

## Генерация Jet (OVM-344)

Jet и tool pin закреплены в `go.mod` на `v2.15.0`. Генератор читает live-схему
PostgreSQL после миграций. Храните сгенерированные `model`, `table` и `view` в
`internal/adapter/postgres/generated`. Путь не зависит от имени БД. Служебная
таблица goose исключена. Редактируйте миграции и запускайте генератор.

Для локальной генерации выделенная PostgreSQL 17 слушает только
`127.0.0.1:55440`. `make jet-db` запускает её через Compose и применяет миграции
Tasks. Передавайте DSN генератору через переменную окружения `JET_DATABASE_DSN`.

```bash
make jet-db
export JET_DATABASE_DSN='postgres://tasks_jet_test@127.0.0.1:55440/tasks_jet_test?sslmode=disable'
make jet-generate
make jet-check
docker compose -f compose.jet.yaml down
```

`JET_SCHEMA` по умолчанию равна `public`. `JET_OUTPUT_DIR` переопределяет путь
вывода. Генерация принимает пустой каталог или дерево файлов Jet по пути без
символических ссылок. `make jet-check` сравнивает временный результат с текущим каталогом и
обнаруживает дрейф схемы. CI запускает проверку на мигрированной компонентной БД.

PostgreSQL-адаптер, очередь исполнения, очередь результатов обучения и хранилище
диспетчера активности используют generated columns с `FromSchema("")`.
pgx выполняет параметризованные Jet-запросы и управляет транзакциями. Для
PostgreSQL применяются следующие точечные выражения.

- Аргументы pgx для nullable UUID, UUID-массивов, JSONB и BYTEA сохраняют
  исходные значения. Сравнения с позициями журналов используют bigint.
- Фиксированные литералы в предикатах сохраняют применимость частичных
  индексов при generic plan. `FETCH FIRST` сохраняет ошибку PostgreSQL для
  отрицательного ограничения.
- Для replay сохранён `AS MATERIALIZED` одноимённого CTE. Jet v2.15.0
  поддерживает `AS` и `AS NOT MATERIALIZED`.
- Встроенные SQL-функции и операторы обслуживают advisory locks, sequence
  editorial, часы БД, JSON, упорядоченный `string_agg` и разность timestamp.
- Бинарный `COPY` при экспорте берёт имена таблицы и колонок из generated columns.

[Общая конвенция Jet](https://github.com/overmindv/docs/blob/main/architecture/jet-generation.md)
