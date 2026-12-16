# Pastebin Backend

Backend REST API, аналогичный Pastebin, разработанный в качестве портфолио-проекта: зарегистрированные пользователи могут создавать текстовые и кодовые заметки (pastes) с настраиваемым сроком действия и уровнем доступа, делиться ими с помощью коротких непредсказуемых ссылок и получать статистику просмотров с eventual consistency через событийный аналитический конвейер.

Проект построен как **модульный монолит (modular monolith)** с фоновой службой (worker), транзакционным Outbox и особым вниманием к корректности работы, безопасности и тестируемости.

## Возможности

- **Pastes**: создание, чтение, обновление и удаление заметок; заголовок, содержимое (≤ 512 KiB), идентификатор языка программирования.
- **Срок действия**: 10 минут, 1 час, 1 день, 1 неделя или бессрочно. Проверка срока действия выполняется при чтении на уровне SQL, поэтому просроченные заметки недоступны даже до их физического удаления.
- **Уровни доступа**: `public` (публичная заметка, доступна в общем списке), `unlisted` (доступна только по ссылке), `private` (доступна только владельцу).
- **Аутентификация**: регистрация и вход с хешированием паролей через Argon2id и JWT (HS256, срок действия access token — 30 минут); авторизация на основе владения заметками.
- **Общий доступ**: случайные публичные идентификаторы длиной 8 символов в системе счисления base62; уникальность обеспечивается ограничением базы данных и повторной генерацией при коллизии.
- **Списки и поиск**: постраничная выдача публичных заметок и список заметок пользователя с поиском по заголовку.
- **Кэширование**: стратегия cache-aside на Redis для чтения заметок с уровнями доступа `public` и `unlisted`; TTL строго ограничивается оставшимся сроком действия заметки, после фиксации изменений в БД выполняется инвалидация кэша. При каждом попадании в кэш права доступа повторно проверяются через PostgreSQL (актуальный уровень доступа и срок действия), поэтому устаревшая запись кэша не может обойти правила авторизации. Заметки `private` не кэшируются.
- **Ограничение частоты запросов (Rate limiting)**: атомарные лимиты по фиксированным временным окнам в Redis (Lua-скрипты) для регистрации, входа, создания заметок, чтения и изменения данных (PATCH/DELETE). При недоступности Redis используется fail-open.
- **События**: транзакционный Outbox → Kafka (`paste.created/updated/deleted`), публикация событий просмотров (`paste.viewed`) по принципу best-effort, идемпотентный аналитический consumer с проверкой схем событий, очередью недоставленных сообщений (DLQ) и повторной доставкой с задержкой, ежедневная агрегация статистики и endpoint `/stats`.
- **Эксплуатация**: структурированные JSON-логи с идентификаторами запросов, health checks для каждого контейнера, корректное завершение работы, запуск всех компонентов одной командой через Docker Compose, миграции Alembic и CI на GitHub Actions.

## Технологический стек

| Уровень | Технологии |
|---|---|
| API | Python 3.12, FastAPI, Pydantic v2, uvicorn |
| Хранение данных | PostgreSQL 17, SQLAlchemy 2.0 (async, asyncpg), Alembic |
| Кэширование и ограничения запросов | Redis 7 (redis-py asyncio, Lua scripting) |
| События | Apache Kafka 3.9 (KRaft, без ZooKeeper), aiokafka |
| Аутентификация | Argon2id (argon2-cffi), JWT (PyJWT, HS256) |
| Качество кода | pytest + pytest-asyncio + httpx, Ruff, mypy (strict), GitHub Actions |
| Сборка и упаковка | uv, многоэтапная сборка Docker-образа (non-root), Docker Compose |

## Архитектура

Из одного Docker-образа запускаются два процесса; PostgreSQL является единственным источником достоверных данных. Redis и Kafka хранят производные данные, которые можно восстановить. API продолжает обслуживать запросы даже при недоступности этих компонентов.

```mermaid
flowchart LR
    C[HTTP client] --> API[api: FastAPI]
    API --> PG[(PostgreSQL 17)]
    API --> RD[(Redis 7)]
    API -. best-effort view events .-> K[(Kafka KRaft)]
    W[worker: outbox publisher + analytics consumer + maintenance] --> PG
    W --> K
```

Внутри каждого процесса используется следующая структура: `router → service (бизнес-правила и границы транзакций) → repository → SQLAlchemy models`. Сквозные механизмы (конфигурация, безопасность, обработка ошибок, middleware и ограничение частоты запросов) находятся в `core/`.

- Операции CRUD записывают событие в **Outbox в рамках той же транзакции**, что и изменение заметки. Это исключает проблему двойной записи (dual-write problem). Worker публикует ожидающие события с `acks=all` и отмечает их как опубликованные. Гарантия доставки — at-least-once.
- Аналитический consumer устраняет дубликаты по `event_id` с помощью таблицы `processed_events` и подтверждает Kafka offsets **только после завершения транзакции базы данных**. Таким образом достигается exactly-once effect при at-least-once delivery.
- События просмотров публикуются по принципу best-effort после отправки ответа клиенту: эти данные имеют большой объём и относительно низкую ценность, поэтому запись каждого просмотра в базу данных не оправдана.

### Почему PostgreSQL, Redis и Kafka?

- **PostgreSQL** — надёжный источник достоверных данных: заметки, пользователи, Outbox, состояние дедупликации и аналитика. Ограничения `UNIQUE`, `CHECK` и `FK` обеспечивают соблюдение инвариантов даже при наличии ошибок в коде.
- **Redis** — используется для двух обоснованных задач: cache-aside при чтении (содержимое заметок отдаётся без передачи больших объёмов данных из БД; лёгкая индексированная проверка доступа позволяет сохранить PostgreSQL источником истины для авторизации) и атомарного ограничения частоты запросов по фиксированным временным окнам. При недоступности Redis обе функции работают по принципу fail-open.
- **Kafka** — отделяет медленную аналитику от быстрых CRUD-операций, буферизует события во время недоступности worker и обеспечивает порядок сообщений для каждой заметки благодаря ключам сообщений. Kafka никогда не находится на синхронном пути обработки HTTP-запроса.

## Схема базы данных

```mermaid
erDiagram
    users ||--o{ pastes : owns
    users {
        bigint id PK
        varchar email UK
        text password_hash
        timestamptz created_at
    }
    pastes {
        bigint id PK
        varchar public_id UK
        bigint owner_id FK
        varchar title
        text content
        varchar language
        varchar visibility
        timestamptz expires_at
        bigint view_count
        timestamptz created_at
        timestamptz updated_at
    }
    outbox_events {
        bigint id PK
        uuid event_id UK
        text event_type
        text aggregate_id
        jsonb payload
        timestamptz published_at
    }
    processed_events {
        uuid event_id PK
        timestamptz processed_at
    }
    analytics_daily {
        date day PK
        int created_count
        int deleted_count
        bigint view_count
    }
```

Миграции: `0001` — пользователи и заметки, `0002` — `ownership NOT NULL`, `0003` — Outbox, дедупликация и аналитика. Все миграции обратимы (`alembic downgrade base` работает).

## Быстрый запуск

Требования: Docker (с Compose v2) и [uv](https://docs.astral.sh/uv/).

```bash
git clone <your-fork-url> pastebin && cd pastebin
cp .env.example .env            # затем настройте JWT_SECRET (openssl rand -hex 32)

docker compose up -d --build    # postgres, redis, kafka, api, worker
docker compose run --rm api alembic upgrade head

curl http://localhost:8000/api/v1/health
# {"status":"ok","checks":{"postgres":"ok","redis":"ok"},"degraded":false}
```

Интерактивная документация OpenAPI доступна по адресу: <http://localhost:8000/docs>.

### Примеры работы с API

```bash
# Регистрация и вход
curl -s -X POST http://localhost:8000/api/v1/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"email":"alice@example.com","password":"correct-horse-battery"}'

TOKEN=$(curl -s -X POST http://localhost:8000/api/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"alice@example.com","password":"correct-horse-battery"}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["access_token"])')

# Создание заметки (по умолчанию: unlisted, срок действия — 1 неделя)
curl -s -X POST http://localhost:8000/api/v1/pastes \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"title":"nginx config","content":"server { listen 80; }","language":"nginx","visibility":"public","expires_in":"1h"}'
# 201 + Location: /api/v1/pastes/aB3xK9Qz

# Чтение (доступно всем), обновление и удаление (только владельцу)
curl -s http://localhost:8000/api/v1/pastes/aB3xK9Qz
curl -s -X PATCH http://localhost:8000/api/v1/pastes/aB3xK9Qz \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"content":"server { listen 8080; }"}'
curl -s -X DELETE http://localhost:8000/api/v1/pastes/aB3xK9Qz \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -o /dev/null -w '%{http_code}\n'   # 204

# Списки, поиск и аналитика
curl -s 'http://localhost:8000/api/v1/pastes?page=1&page_size=20'
curl -s 'http://localhost:8000/api/v1/users/me/pastes?q=nginx' -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8000/api/v1/stats
```

Ошибки возвращаются в едином формате:

```json
{"error": {"code": "paste_not_found", "message": "Paste not found.", "details": null}}
```

Правила доступа: заметка, которую пользователь не может прочитать, возвращает `404` (существование приватных заметок не раскрывается); заметка доступна для чтения, но не принадлежит пользователю — при попытке изменения возвращается `403`; просроченная заметка возвращает `404` для всех пользователей.

## Конфигурация

Все параметры конфигурации задаются через переменные окружения (pydantic-settings). См. `.env.example`.

| Переменная | Значение по умолчанию | Назначение |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://pastebin:pastebin@localhost:5432/pastebin` | DSN для асинхронного подключения к PostgreSQL |
| `REDIS_URL` | `redis://localhost:6379/0` | Кэширование и ограничение частоты запросов |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` | Брокер событий |
| `JWT_SECRET` | — (**обязательная**, ≥ 32 символов) | Ключ подписи HS256; приложение не запускается без него |
| `JWT_TTL_SECONDS` | `1800` | Время жизни access token |
| `LOG_LEVEL` | `INFO` | DEBUG/INFO/WARNING/ERROR/CRITICAL |
| `CACHE_TTL_SECONDS` | `300` | Максимальное время жизни кэша (ограничивается сроком действия заметки) |
| `CACHE_TTL_JITTER_SECONDS` | `30` | Случайное смещение TTL |
| `BODY_MAX_BYTES` | `1048576` | Максимальный размер тела запроса (включая chunked uploads) |
| `POSTGRES_USER/PASSWORD/DB` | `pastebin` | Параметры инициализации БД в Docker Compose |

Секреты не включаются в Git; `.env` добавлен в `.gitignore`. Пример секрета предназначен только для локальной разработки — для любых других сценариев сгенерируйте собственный.

## Тестирование

```bash
docker compose up -d postgres redis kafka   # инфраструктура для тестов
uv sync
uv run pytest                               # 130 тестов; создаёт pastebin_test и выполняет реальные миграции
uv run pytest --cov --cov-fail-under=85     # проверка покрытия (сейчас около 95%)
uv run ruff check . && uv run ruff format --check .
uv run mypy                                 # строгая проверка типов
```

- API-тесты запускают реальное ASGI-приложение через httpx с использованием настоящих PostgreSQL и Redis. Kafka заменяется тестовой реализацией, перехватывающей события на уровне DI.
- Тесты worker проверяют publisher (ошибка → записи остаются ожидающими публикации → восстановление), идемпотентную обработку (повторная доставка учитывается один раз), обработку некорректных сообщений через DLQ, порядок подтверждения offsets и обслуживание данных.
- Два интеграционных теста выполняются с **настоящим Kafka-брокером** (автоматически пропускаются, если брокер недоступен): публикация Outbox → брокер и повторная доставка дублирующихся событий просмотров.
- CI (GitHub Actions) выполняет lint, строгую проверку типов, миграции up/down/up на чистой базе данных, полный набор тестов с проверкой покрытия и сборку Docker-образа.

## Структура проекта

```text
src/pastebin/
├── main.py            # фабрика приложения, lifespan, middleware
├── worker.py          # публикация Outbox + consumer + циклы обслуживания
├── core/              # конфигурация, безопасность, ошибки, middleware, rate limit, логирование
├── db/                # фабрика engine/session, декларативная база
├── users/             # аутентификация: router, service, repository, models, deps
├── pastes/            # CRUD: router, service, repository, models, cache, access
├── outbox/            # модель Outbox, repository, цикл публикации
├── events/            # версионируемые схемы событий, topics, producer
└── analytics/         # идемпотентный consumer, ежедневная статистика, обслуживание, /stats
alembic/               # миграции (0001–0003)
tests/                 # unit / api / worker (+ интеграционные тесты с реальным брокером)
docs/                  # архитектура, база данных, API, потоки данных, ADR, заметки по изучению
```

## Документация

- [docs/architecture.md](docs/architecture.md) — слои приложения, модули и правила зависимостей
- [docs/database.md](docs/database.md) — схема БД, индексы и решения по транзакциям
- [docs/api.md](docs/api.md) — контракт API, матрица доступа и ограничения частоты запросов
- [docs/data-flow.md](docs/data-flow.md) — жизненный цикл запросов и событий, сценарии сбоев
- [docs/kafka-explained.md](docs/kafka-explained.md) — объяснение событийного конвейера (на русском)
- [docs/decisions/](docs/decisions/) — 10 Architecture Decision Records
- [docs/interview-preparation.md](docs/interview-preparation.md) — 120 вопросов и ответов по реализации проекта (на русском)

## Известные ограничения

- Один Kafka-брокер (RF=1): потеря брокера приводит к потере необработанных событий, находящихся в топиках; CRUD-события можно восстановить из Outbox. В production следует использовать RF=3.
- JWT только с access token: refresh token и серверная возможность отзыва токенов отсутствуют (окно действия — 30 минут).
- Кэшированные ответы могут содержать устаревший `view_count` в течение TTL кэша; значение в базе данных синхронизируется в течение нескольких секунд.
- Кэшированное содержимое и метаданные могут быть устаревшими в течение TTL (≤ 300 секунд) из-за гонки при повторном заполнении кэша. Конфиденциальность при этом не нарушается: при каждом попадании в кэш права доступа повторно проверяются через базу данных (visibility, удаление, срок действия).
- Каждое попадание в кэш требует одного лёгкого индексированного `SELECT` для повторной проверки доступа. Кэш экономит передачу содержимого, но не устраняет сам запрос к БД.
- Используется offset pagination (для текущего масштаба достаточно; keyset pagination может быть добавлена в будущем).
- Для идентификации при rate limiting используется непосредственный IP-адрес клиента. При работе за reverse proxy сначала необходимо настроить доверенные forwarded headers.
- Регистрация раскрывает факт существования email (409). Риск снижается ограничением частоты запросов; подтверждение email может быть добавлено в будущем.
- Outbox publisher удерживает транзакцию БД во время сетевого взаимодействия (пакет ≤ 100 записей, timeout 5 секунд). Для данного проекта это приемлемо; claim-протокол может быть реализован в будущем.

## Возможные улучшения

Refresh tokens и denylist, защита заметок паролем, анонимные заметки, keyset pagination, поиск с использованием trigram, метрики Prometheus, delayed double-delete, оптимистичная блокировка при PATCH, изолированный тестовый брокер, нагрузочное тестирование.

## Лицензия

[MIT](LICENSE)
