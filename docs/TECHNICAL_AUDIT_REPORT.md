# Технический аудит Pastebin Backend

**Дата аудита:** 2026-12-16
**Аудитор:** независимая проверка в ролях Senior Python Backend Engineer / Software Architect / Security Reviewer / QA Engineer
**Объект:** репозиторий `my_pastebin` (ветка `main`, коммитов нет — все файлы untracked)
**Метод:** сплошное чтение исходников (`src/`, `tests/`, `alembic/`, `docker/`, `.github/`, `docs/`), фактический запуск линтеров, типизации, тестов, миграций, сборки Docker и полного стека. Все команды и их реальные результаты — в разделе 17.

Статусы требований: **VERIFIED** / **PARTIALLY VERIFIED** / **NOT IMPLEMENTED** / **NOT VERIFIED** / **FAILED** (определения — в задании на аудит).

---

## 1. Executive summary

Проект представляет собой **модульный монолит** Pastebin-бэкенда: FastAPI API + отдельный background worker, PostgreSQL как единственный source of truth, Redis для cache-aside и rate limiting, Kafka для event-driven аналитики через transactional outbox.

**Что реально работает (подтверждено запуском):**

- Полный CRUD pastes с ownership-based access control, visibility (`public`/`unlisted`/`private`), expiration policies, enforcement истечения на уровне SQL-запросов.
- Регистрация/логин: Argon2id (t=3, m=64 MiB, p=4 — проверено фактически), JWT HS256 с pinned algorithm и обязательными `exp/sub/iat`.
- Redis cache-aside (private никогда не кэшируется) и Lua-атомарный fixed-window rate limiting; fail-open при недоступности Redis — проверено тестами.
- Transactional outbox: мутация paste и outbox-запись коммитятся в одной транзакции (проверено тестом на rollback); publisher с `acks=all` + idempotent producer; consumer с dedupe по `event_id` и commit offsets **после** DB commit.
- **111 тестов прошли** (26 unit + 69 API + 16 worker), покрытие **94%** (измерено, не оценено). 2 интеграционных теста прошли на **реальном Kafka-брокере**.
- Ruff lint, Ruff format, mypy strict — чисто. Миграции `upgrade → downgrade → upgrade` с нуля — успешно. Docker-образ собирается, все 5 контейнеров healthy, E2E-сценарий из README воспроизведён вручную (register → create → read → patch → delete, `view_count` сошёлся до 4 после 4 GET, outbox опубликован).

**Главные проблемы (подробно в разделе 14–15):**

1. **`alembic check` падает (exit 255):** модели объявляют PK как `Integer`, миграции создают `BIGINT` — model/migration drift. Функционально безвредно на текущем масштабе, но ломает autogenerate и CI-gate на консистентность схемы.
2. **Worker crash-loop сценарий:** `run_consumer` ловит только `SQLAlchemyError`/`KafkaError`, а DLQ-отправка может бросить `KafkaUnavailableError`/`TimeoutError` — при poison message + недоступной Kafka процесс падает (restart policy восстанавливает, данные не теряются, но это незапланированный crash).
3. **Окно утечки private-контента через stale cache** (≤ ~330 с) при смене visibility public→private, если post-commit `DEL` не прошёл или сработала stale-repopulation race. Частично документировано, но сценарий смены visibility — нет.
4. **PATCH/DELETE не rate-limited**, хотя `docs/data-flow.md` утверждает обратное; аутентифицированный пользователь может неограниченно раздувать `outbox_events`.
5. **CI никогда не запускался удалённо:** в репозитории ноль коммитов, remote не настроен. Workflow существует и выглядит корректно, но его исполнение на GitHub Actions — NOT VERIFIED.

**Критических уязвимостей (data loss, обход авторизации, injection) не обнаружено.** SQL полностью параметризован, секреты не в Git, пароли/контент не логируются, access control проверен негативными тестами. Проект существенно выше среднего уровня Junior-портфолио по инженерной дисциплине; основные замечания — надёжность пограничных сценариев и рассинхрон документации с кодом.

---

## 2. Фактическая структура проекта

```
my_pastebin/
├── src/pastebin/
│   ├── main.py            # app factory, lifespan, middleware (73 строки)
│   ├── worker.py          # entrypoint worker: 3 asyncio loops (101)
│   ├── health.py          # GET /api/v1/health
│   ├── core/              # config, deps, errors, logging, middleware,
│   │                      # openapi, ratelimit, schemas, security
│   ├── db/                # base (DeclarativeBase), session, errors
│   ├── users/             # router, schemas, service, repository, models, deps
│   ├── pastes/            # router, schemas, service, repository, models,
│   │                      # access, cache, deps, events, expiration, ids
│   ├── outbox/            # models, repository, publisher
│   ├── events/            # producer, schemas, topics
│   └── analytics/         # consumer, processor, models, maintenance, router
├── alembic/               # env.py (async), versions/0001–0003
├── tests/                 # unit/ (6 файлов), api/ (12), worker/ (4), conftest, helpers
├── docker/Dockerfile      # multi-stage, non-root
├── docker-compose.yml     # postgres, redis, kafka, api, worker
├── .github/workflows/ci.yml
├── docs/                  # architecture, api, database, data-flow, 10 ADR,
│                          # learning-notes, interview-preparation (RU), implementation-plan
├── pyproject.toml, uv.lock, alembic.ini
├── .env.example, .gitignore, .dockerignore, README.md, LICENSE (MIT)
```

Объём: `src/` + `tests/` ≈ 3900 строк Python (51 файл в `src/`, 23 файла тестов). Виртуальные окружения и кеши (`.venv`, `.mypy_cache`, `.pytest_cache`, `.ruff_cache`) исключены из аудита и закрыты `.gitignore`.

---

## 3. Анализ архитектуры

### 3.1 Стиль и слои

**Модульный монолит, module-first layout.** Каждый бизнес-модуль (`users`, `pastes`, `analytics`) владеет цепочкой `router → service → repository → models`. Cross-cutting concerns вынесены в `core/`, инфраструктура БД — в `db/`. Два deployable-процесса из одного образа: `api` (uvicorn) и `worker` (`python -m pastebin.worker`).

Фактическая диаграмма (соответствует коду, не документации):

```mermaid
flowchart TB
    C[HTTP client] --> MW[middleware: RequestID / BodySizeLimit / SecurityHeaders]
    MW --> R[routers: auth, users, pastes, stats, health]
    R --> S[services: UserService, PasteService]
    S --> REPO[repositories: UserRepository, PasteRepository]
    REPO --> PG[(PostgreSQL 17)]
    S --> CACHE[PasteCache]
    CACHE --> RD[(Redis 7)]
    R --> RL[RateLimiter Lua]
    RL --> RD
    R -. BackgroundTasks: paste.viewed .-> EP[EventProducer lazy]
    EP -. best-effort .-> K[(Kafka KRaft)]
    subgraph worker [worker process]
        PUB[outbox publisher loop]
        CON[analytics consumer loop]
        MNT[maintenance loop]
    end
    PUB --> PG
    PUB --> K
    K --> CON
    CON --> PG
    CON -. poison .-> DLQ[paste-events-dlq]
    MNT --> PG
```

### 3.2 Ответы на вопросы задания

1. **Бизнес-логика отделена от HTTP handlers — VERIFIED.** Роутеры (`pastes/router.py`, `users/router.py`) только парсят/валидируют, вызывают один метод сервиса и мапят результат. Исключение: `analytics/router.py:15-39` содержит SQL-запросы прямо в хендлере `/stats` (нет service/repository слоя для аналитики) — нарушение заявленного правила, но масштаб модуля это оправдывает; отмечено как минорное отклонение.
2. **Repository-абстракции обоснованы — VERIFIED.** Конкретные классы без ABC (`pastes/repository.py`, `users/repository.py`), инкапсулируют SQL одного агрегата. ADR-0001/architecture.md §5.1 явно объясняет отказ от интерфейсов («второй реализации никогда не будет»). Это разумное решение, не overengineering.
3. **Сессии управляются корректно — VERIFIED.** Одна `AsyncSession` на запрос через `Depends(get_session)` (`db/session.py:22-25`), `expire_on_commit=False`, закрытие через `async with` (rollback незакоммиченного при закрытии). Запись — ровно одна явная транзакция в сервисе (`async with session.begin()`). Нюанс: auth-зависимость делает `session.commit()` (`users/deps.py:40`), чтобы закрыть read-транзакцию перед явной write-транзакцией сервиса — задокументировано в `docs/data-flow.md`, работает, но это неочевидный coupling между auth и transaction policy.
4. **Лишняя сложность:** не обнаружено существенной. Отсутствуют Celery, UoW-фреймворки, ABC-порты, CQRS — всё перечислено как deliberately absent (architecture.md §8) и действительно отсутствует. Единственный distributed-паттерн (outbox) решает реальную dual-write проблему.
5. **Циклические зависимости:** не обнаружено. Направление импортов: `routers → services → repositories → models`, `pastes → users.models/users.deps` (разрешено правилом), `analytics → pastes.models/events.schemas`, `outbox → events`. `events` ничего бизнесового не импортирует. Небольшая странность: `analytics/consumer.py:12` импортирует `wait_or_stop` из `outbox/publisher.py` — утилита живёт не в своём модуле (минорный smell, не цикл).
6. **Соответствие docs/:** в целом соответствует, но есть рассинхроны (см. раздел 15, O4): `data-flow.md` обещает rate limit на PATCH (в коде нет), тело §6 говорит «daily aggregate tables are backlog» (реализованы), `api.md §3.10` указывает `/health` вместо фактического `/api/v1/health` (отклонение D4 задокументировано только в architecture.md), диаграмма architecture.md рисует `worker → Redis` (worker Redis не использует).

### 3.3 DI, конфигурация, ошибки, логирование, типизация

- **DI — VERIFIED:** FastAPI `Depends` для request-scoped объектов (session, repositories, services, current user, rate limiter); инфраструктурные синглтоны (engine, Redis, producer, cache) создаются в lifespan и живут в `app.state` (`main.py:37-47`). Тесты подменяют producer на том же seam (`tests/conftest.py:68`).
- **Конфигурация — VERIFIED:** один `Settings` (pydantic-settings), env + `.env`, `SecretStr` для JWT, валидация `log_level`, fail-fast при `JWT_SECRET` < 32 символов (`main.py:33-36`). `.env.example` полный, `.env` в `.gitignore`.
- **Ошибки — VERIFIED:** доменная иерархия `AppError` (`core/errors.py`), uniform envelope `{"error": {code, message, details}}`, обработчики для validation/HTTP/unhandled. Validation handler вырезает `input`/`ctx`/`url` — контент paste не эхом возвращается (проверено тестом `test_validation_error_does_not_echo_content`). Unhandled → 500 generic, traceback только в лог.
- **Логирование — VERIFIED:** structlog JSON в stdout, `X-Request-ID` генерируется/пропагируется и биндится через contextvars (`core/middleware.py:15-50`). Пароли, токены и контент paste в логах не встречаются (проверено чтением всех logger-вызовов). Нюанс: `path` логируется целиком, включая `public_id` private paste — это capability-идентификатор в логах, низкий риск, контент не утекает.
- **Типизация — VERIFIED:** mypy strict по `src/` чистый (51 файл), PEP 695 generics (`PaginatedResponse[T]`), `Mapped[]` стиль SQLAlchemy 2.x. Тесты не типизированы (обычная практика).

---

## 4. Анализ базы данных

### 4.1 Фактическая схема (снята с живой БД после миграций, `\d pastes`)

| Таблица | Ключевые колонки | Constraints / Indexes |
|---|---|---|
| `users` | `id` BIGINT IDENTITY PK, `email` varchar(254), `password_hash` text, `created_at` timestamptz | UNIQUE `users_email_key` |
| `pastes` | `id` BIGINT IDENTITY PK, `public_id` varchar(12), `owner_id` BIGINT NOT NULL FK→users, `title` varchar(200), `content` text, `language` varchar(32) NULL, `visibility` varchar(10), `expires_at` timestamptz NULL, `view_count` BIGINT, `created_at`/`updated_at` timestamptz | UNIQUE `pastes_public_id_key`; FK `ON DELETE CASCADE`; CHECK: `octet_length(content) <= 524288`, language regex, visibility IN (...), `view_count >= 0`; индексы `ix_pastes_owner_created (owner_id, created_at DESC, id DESC)`, partial `ix_pastes_public_created` WHERE visibility='public', partial `ix_pastes_expires` WHERE expires_at IS NOT NULL |
| `outbox_events` | `id` BIGINT IDENTITY PK, `event_id` uuid UNIQUE, `event_type` text, `aggregate_id` text, `payload` jsonb, `created_at`, `published_at` NULL | partial `ix_outbox_pending (id)` WHERE published_at IS NULL |
| `processed_events` | `event_id` uuid PK, `processed_at` timestamptz | dedupe-таблица consumer |
| `analytics_daily` | `day` date PK, `created_count` int, `deleted_count` int, `view_count` bigint | daily aggregates |

```mermaid
erDiagram
    users ||--o{ pastes : "owns (FK CASCADE)"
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

`outbox_events`, `processed_events`, `analytics_daily` не имеют FK на `pastes` — намеренно: outbox-запись о удалении должна переживать удаление paste (проверено: `paste.deleted` публикуется после DELETE).

### 4.2 Engine, pooling, async

- `create_async_engine(database_url, pool_pre_ping=True)` (`db/session.py:15`) — asyncpg, genuinely async. Pool — дефолтный (pool_size=5, max_overflow=10), явного тюнинга нет; для заявленного масштаба (≤100 RPS) достаточно.
- Все запросы через `await session.execute(...)`; блокирующих вызовов в async-пути не найдено. Argon2 (CPU-heavy) вынесен в threadpool через `anyio.to_thread` (`core/security.py:32-42`) — корректно.

### 4.3 Миграции

- 3 ревизии: `0001` users+pastes, `0002` ownership NOT NULL (с удалением анонимных строк), `0003` outbox+dedupe+analytics. Async `env.py`, URL из `DATABASE_URL`.
- **VERIFIED:** цикл `upgrade head → downgrade base → upgrade head` на пустой БД `pastebin_audit` выполнен успешно (exit 0). Все миграции обратимы.
- **FAILED: `alembic check`** (exit 255) — autogenerate видит `modify_type BIGINT → Integer` на `users.id`, `pastes.id`, `outbox_events.id`. Причина: в моделях PK объявлены как `Mapped[int] = mapped_column(primary_key=True)` (SQLAlchemy по умолчанию Integer), а миграции создают `sa.BigInteger().Identity`. В живой БД колонки BIGINT (подтверждено `\d`), функционального влияния на текущем масштабе нет, но: (а) будущий `alembic revision --autogenerate` сгенерирует мусорные миграции; (б) нельзя добавить `alembic check` в CI как gate. См. finding I1.

### 4.4 Транзакции, конкурентность, инварианты

1. **Transaction boundaries — VERIFIED.** Каждая мутирующая операция сервиса — одна явная транзакция: paste + outbox атомарно (`pastes/service.py:66-83, 120-143, 148-162`). Тест `test_failed_create_leaves_no_paste_and_no_event` подтверждает полный rollback при падении после INSERT paste.
2. **DB constraints защищают инварианты — VERIFIED.** UNIQUE `public_id` (collision retry ≤5 в сервисе, оба исхода покрыты тестами), UNIQUE email, CHECK на размер/visibility/language/view_count, FK CASCADE. Даже баг в коде не создаст paste >512 KiB или невалидную visibility.
3. **Конкурентные запросы:** write-пути берут `FOR UPDATE` (`repository.py:21-31`) — concurrent PATCH/DELETE сериализуются на строке. Create защищён UNIQUE+retry. **Гонка cache invalidation** (читатель repopulate-ит кэш старым значением параллельно с post-commit DEL) существует, ограничена TTL ≤300 с и задокументирована; сценарий смены visibility усиливает её до confidentiality-риска (finding I2). Проверки concurrent requests в тестах нет (см. раздел 9).
4. **Session leaks:** не найдено — все сессии через context managers; worker loops открывают короткие транзакции на батч.
5. **N+1:** отсутствует — списки собираются из одного SELECT, relationships не загружаются, `view_count` обновляется одним UPDATE на public_id в батче.
6. **Pagination:** offset (`page`, `page_size` 1–100), `COUNT(*)` с теми же фильтрами; partial-индексы покрывают ORDER BY. Deep pagination (огромный `page`) не ограничен сверху — на масштабе ≤1M строк терпимо, keyset заявлен как backlog.
7. **Search:** `ILIKE '%q%'` по title только своих pastes, метасимволы `%`, `_`, `\` экранируются (`repository.py:64-66`, проверено тестом). Trigram-индекса нет — seq scan в пределах строк владельца; для масштаба допустимо.

---

## 5. API и бизнес-логика

### 5.1 FastAPI: инициализация, роутеры, валидация

- App factory `create_app(settings)` (`main.py:27`), versioned prefix `/api/v1`, теги `auth/users/pastes/stats/health`. OpenAPI генерируется, `/openapi.json` проверен тестом; общие error responses объявлены через `COMMON_ERROR_RESPONSES` (`core/openapi.py`).
- Pydantic v2 схемы с нетривиальной валидацией: content считается **в байтах UTF-8** (не символах), NUL-байты отклоняются на edge (422 вместо driver 500), `PasteUpdate` различает omitted/explicit null (`exclude_unset` + валидаторы), пустой PATCH отклоняется. Всё покрыто unit- и API-тестами.
- HTTP semantics корректны: 201+Location на create, 204 на delete, 404 на unreadable (включая expired и private-not-owner — existence не раскрывается), 403 на readable-but-not-owned write, 409 на conflict, 413 на body cap, 422 на validation, 429+Retry-After. Проверено тестами и живым E2E.
- **Blocking operations в async endpoints:** не найдено (Argon2 в threadpool; всё остальное — async I/O).
- **Concurrency issues:** см. 4.4.3 и finding I2.
- **Missing input validation:** существенных нет. Мелочь: `public_id` в path не валидируется по алфавиту/длине (любая строка уходит в параметризованный SELECT — безопасно, просто лишний запрос).
- **Непоследовательности:** `/stats` без `response_model` (OpenAPI-схема нетипизирована) и без rate limit; `/health` под `/api/v1` вместо заявленного в api.md `/health` (D4).

### 5.2 Execution flows (фактические)

**Create:** HTTP → middleware (RequestID, BodySizeLimit ≤1 MiB включая chunked) → `create_rate_limit` (30/мин на user) → `get_current_user` (JWT decode + SELECT user + commit read-tx) → Pydantic `PasteCreate` → `PasteService.create`: одна транзакция {INSERT paste (public_id retry ≤5) + INSERT outbox `paste.created` (payload без content)} → COMMIT → 201 + Location.

**Read:** middleware → `read_rate_limit` (120/мин на IP) → optional auth (invalid token = 401, отсутствие = anonymous) → `PasteService.get`: cache GET `paste:{id}` → hit: re-check visibility≠private и `is_expired` по payload → miss: SELECT с `expires_at > now()` **в SQL** → `can_read` → 404/200 → cache SET (только public/unlisted, TTL capped) → BackgroundTasks: `paste.viewed` best-effort после ответа.

**Update/Delete:** required auth → `FOR UPDATE` SELECT (non-expired) → can_read? 404 : can_write? 403 → одна транзакция {мутация + outbox event} → COMMIT → post-commit cache DEL → 200/204.

**List/Search:** `GET /pastes` (public feed, anonymous) и `GET /users/me/pastes?q=` (owner, все visibility кроме expired) → COUNT + SELECT с индексами → `PaginatedResponse[PasteSummary]` (без content).

### 5.3 Ключевой вопрос: доступен ли expired paste до cleanup?

**Нет — VERIFIED.** Истечение фильтруется в SQL (`expires_at IS NULL OR expires_at > now()`, `repository.py:16,26,43,62`) во всех путях: get, get_for_update, оба листинга. Cache-hit дополнительно re-check-ит `expires_at` из payload (`service.py:95-99`), TTL кэша capped остатком жизни. Физическое удаление (maintenance, батчи по 1000) — только reclaim storage. Тест `test_expired_paste_inaccessible_everywhere` проверяет GET/PATCH/DELETE/listing, `test_cached_entry_not_served_after_expiry` — кэш. Сравнение идёт по часам БД (`now()`), app/DB clock skew не может «воскресить» paste. Единственный нюанс: jitter добавляется **после** cap (TTL может пережить expiry на ≤30 с), но re-check на hit делает это безопасным (finding O1).

### 5.4 Реализованный функционал Pastes

| Операция | Статус | Evidence |
|---|---|---|
| Create | VERIFIED | service.py:53-89, тесты CRUD + collision |
| Read | VERIFIED | service.py:91-107, cache + access тесты |
| Update (PATCH, partial) | VERIFIED | service.py:117-145, exclude_unset тесты |
| Delete (hard) | VERIFIED | service.py:147-163, повторный DELETE → 404 |
| Unique ID | VERIFIED | `secrets` base62, 8 символов (62^8 ≈ 2.2e14), UNIQUE + retry ≤5 → 409 при исчерпании |
| Expiration | VERIFIED | 10m/1h/1d/1w/never; PATCH recomputes from now (A3) |
| Visibility | VERIFIED | public/unlisted/private; private не кэшируется, не листится |
| Ownership | VERIFIED | owner_id NOT NULL, can_read/can_write, 404/403 ordering |
| Language metadata | VERIFIED | slug regex, Pydantic + DB CHECK |
| Content-size | VERIFIED | 512 KiB UTF-8 (Pydantic bytes + DB CHECK) + 1 MiB body cap |
| Pagination | VERIFIED | offset, page_size ≤100, total |
| Search | VERIFIED | title ILIKE, escaped, owner-scoped |
| Statistics | VERIFIED | /stats из analytics_daily; eventually consistent |

Missing validations / edge cases: не найдено критичных. Мелкие: отсутствие rate limit на writes (I4), отсутствие upper bound на `page`, `/stats` без лимита (I7).

---

## 6. Анализ Redis

**Redis используется осмысленно, не декоративно — VERIFIED.** Две роли:

1. **Cache-aside** (`pastes/cache.py`): ключ `paste:{public_id}`, значение — JSON DTO `PasteRead`. TTL = `min(300, seconds_until_expiry)` + jitter 0–30 с. Private **никогда** не пишется в кэш (`service.py:105`); cache-hit дополнительно проверяет visibility и expiry. Инвалидация — post-commit `DEL` на update/delete (invalidation, не rewrite). Тесты подтверждают: второй read без SELECT к БД (`query_counter`), инвалидация на PATCH/DELETE, TTL cap, private не кэшируется, reads/writes переживают Redis outage.
2. **Rate limiting** (`core/ratelimit.py`): fixed window, ключ `rl:{scope}:{identity}:{window}`, Lua-скрипт атомарный INCR+EXPIRE (защита от counter без TTL при crash между командами). Лимиты: register 5/ч/IP, login 10/мин/IP, create 30/мин/user, read 120/мин/IP. 429 + корректный Retry-After. Все лимиты проверены тестами до срабатывания.

**Поведение при недоступности Redis — VERIFIED (тесты с BrokenRedis/stub):** cache get/set/delete логируют warning и продолжают (DB path); rate limiter **fail-open** (документированный trade-off: availability over strictness); `/health` возвращает `degraded: true`, но 200.

**Может ли private утечь через кэш?** Прямой записи private в кэш нет. Но существует окно: paste был public/unlisted и закэширован → PATCH в private → post-commit DEL не прошёл (Redis blip) или читатель repopulate-ил кэш старым значением concurrently → anonymous получает private-контент до истечения TTL (≤ ~330 с). Это finding I2; README документирует общую race, но не сценарий смены visibility и не отказ DEL.

**Корректность ключей/TTL:** ключи не коллидируют между scope; TTL jitter добавляется после cap (O1, безопасно из-за re-check). Distributed rate limiting корректен для нескольких API-реплик (общий Redis, атомарный Lua). Identity — прямой `request.client.host`; за reverse proxy все запросы будут иметь один IP (задокументировано в README; trusted forwarded headers не настроены).

---

## 7. Kafka и Outbox

### 7.1 Фактическая конфигурация

- Broker: `apache/kafka:3.9.1`, KRaft (без ZooKeeper), single node, RF=1, `auto.create.topics.enable=false`. Топики создаёт worker (`worker.py:28-53`): `paste-events` (3 партиции, retention 7d), `paste-views` (3, 3d), `paste-events-dlq` (3, 14d).
- Producer (`events/producer.py`): lazy start (API стартует и обслуживает без Kafka), `acks=all`, `enable_idempotence=True`, request_timeout 5s, connect timeout 3s, cooldown 10s после неудачного connect. Два режима: `send_reliable` (outbox, raise on failure) и `send_best_effort` (views, at-most-once, логирует и глотает ошибки).
- Consumer (`worker.py:64-72`): group `analytics-worker`, `enable_auto_commit=False`, `auto_offset_reset=earliest`, max_poll_records=500, подписка на оба топика.
- Event schema (`events/schemas.py`): envelope `{event_id: uuid4, event_type, schema_version: 1, occurred_at, aggregate_id, payload}`; типизированные payload-модели; **content paste в события не попадает** (проверено тестом). Key = `aggregate_id` (public_id) → per-paste ordering в пределах партиции.

### 7.2 Transactional Outbox — проверка по пунктам задания

1. **Бизнес-операция и outbox в одной PG-транзакции — VERIFIED.** `stage_event` добавляет строку в сессию без commit (`outbox/repository.py:11-20`), commit один в сервисе. Тест на rollback подтверждает атомарность.
2. **Recovery publisher после crash — VERIFIED.** `publish_pending_batch`: одна транзакция {`SELECT ... FOR UPDATE SKIP LOCKED LIMIT 100` → sequential `send_reliable` (await acks) → `mark_published` → COMMIT}. Crash после ack до commit → строки остаются pending → republish. Тест `test_publish_failure_keeps_rows_pending_then_recovers` + real-broker тест подтверждают.
3. **События могут публиковаться более одного раза — ДА, at-least-once.** Это заявлено и честно: exactly-once delivery не гарантируется и не заявляется.
4. **Consumer обрабатывает дубликаты — VERIFIED.** Dedupe-insert `event_id` в `processed_events` (`ON CONFLICT DO NOTHING ... RETURNING`) + эффекты в одной транзакции (`processor.py:65-105`). Дубликат view считается один раз — проверено и на fake records, и на реальном брокере. Retention dedupe (14d) > retention топиков (7d/3d) — redelivery не обгоняет dedupe-состояние.
5. **Unpublished events могут застрять?** При недоступной Kafka строки копятся в PG (backoff 1→30s), после восстановления дренируются. При crash publisher — то же. Потерять committed событие нельзя. Ограничение: publisher держит транзакцию во время сетевого I/O (I5).
6. **Ordering:** sequential await в батче + key=public_id → per-aggregate order внутри партиции. Cross-topic ordering (views vs CRUD) не гарантируется, но эффекты коммутативны (счётчики), view удалённого paste обновляет 0 строк — корректно.

### 7.3 Фактический event flow

```mermaid
sequenceDiagram
    participant C as Client
    participant API as API
    participant PG as PostgreSQL
    participant P as Outbox publisher (worker)
    participant K as Kafka
    participant CON as Consumer (worker)
    C->>API: POST /pastes
    API->>PG: BEGIN; INSERT paste; INSERT outbox; COMMIT
    API-->>C: 201 (Kafka не участвует)
    loop каждые ~0.5s
        P->>PG: SELECT pending FOR UPDATE SKIP LOCKED
        P->>K: send_reliable (acks=all, key=public_id)
        P->>PG: mark_published; COMMIT
    end
    C->>API: GET /pastes/{id}
    API-->>C: 200
    API-)K: paste.viewed (best-effort, после ответа)
    CON->>K: getmany (≤500)
    CON->>PG: BEGIN; dedupe insert + view_count/daily upserts; COMMIT
    CON->>K: commit offsets (после DB commit)
    Note over CON,K: poison → 3 retry → paste-events-dlq
```

### 7.4 Failure modes (проанализированы по коду; частично проверены тестами)

| Сбой | Стадия | Последствие |
|---|---|---|
| PG down | CRUD | 500, ничего не записано; /health 503; worker loops ретраят с backoff |
| Kafka down | create/read | CRUD не затронут (outbox буферизует в PG); view events теряются (at-most-once, by design) |
| Publisher crash | после ack, до commit | republish → дубликаты → dedupe на consumer |
| Consumer crash | после DB commit, до offset commit | redelivery → dedupe делает эффект идемпотентным |
| PG down | consumer batch | `seek()` назад + offset commit НЕ делается → redelivery после восстановления (проверено тестом) |
| Poison message | consumer | 3 in-process retry → DLQ + skip; валидные записи батча обрабатываются (проверено тестом) |
| **Poison + Kafka down** | DLQ send | `send_raw` бросает `KafkaUnavailableError`/`TimeoutError`, которые `run_consumer` **не ловит** → crash процесса → restart → redelivery → potential crash-loop (finding I3). Данные не теряются. |
| Kafka down навсегда | worker start | `ensure_topics` ретраит бесконечно; maintenance не стартует (expired rows копятся, но скрыты read-time фильтром) — O9 |

**Exactly-once processing НЕ заявляется и НЕ гарантируется** — гарантируется exactly-once *effect* поверх at-least-once delivery для аналитики, что корректно реализовано и честно описано. DLQ — только изоляция poison; отдельного consumer/reprocessor для DLQ нет (ручной разбор подразумевается).

**Kafka genuinely integrated, не декоративна:** реальный producer/consumer, реальные топики, проверено двумя интеграционными тестами на живом брокере и E2E (view_count сошёлся, outbox опубликован — логи worker приложены в разделе 17). При этом архитектура честно деградирует без Kafka — это сильная сторона.

---

## 8. Анализ безопасности

| Аспект | Статус | Evidence / комментарий |
|---|---|---|
| Регистрация | VERIFIED | EmailStr, нормализация lowercase, password 8–128 (cap против Argon2-DoS), rate limit 5/ч/IP |
| Password hashing | VERIFIED | Argon2id, фактические параметры t=3, m=65536 KiB (64 MiB), p=4 — выше OWASP-минимума; хеширование в threadpool |
| JWT | VERIFIED | HS256 pinned (`algorithms=[HS256]`), `require: [exp, sub, iat]`, TTL 1800s; тесты: expired, tampered, foreign-secret, alg=none, без exp, удалённый user — все 401 |
| Auth dependencies | VERIFIED | required/optional режимы; present-but-invalid token на optional route → 401 (explicit beats silent) |
| Authorization | VERIFIED | can_read→404 / can_write→403 ordering; private existence не раскрывается; негативные тесты на все комбинации |
| Timing attacks | VERIFIED | dummy Argon2 verify при неизвестном email (`security.py:10-11,27-29`); одинаковый 401 envelope проверен тестом |
| Rate limiting | VERIFIED | см. раздел 6; fail-open при Redis outage — документированный trade-off |
| Request-size limits | VERIFIED | 1 MiB middleware, включая chunked bodies (буферизация с cap; тесты на chunked over/within limit) |
| Input validation | VERIFIED | bytes-cap content, NUL reject, slug regex, enum visibility/expires, pagination bounds, q ≤200 + LIKE escape |
| Secret management | VERIFIED | `.env` git-ignored, `SecretStr`, fail-fast на короткий JWT_SECRET, `.env.example` без реальных секретов. Реальные секреты при аудите не читались. `.env.example` содержит рабочий dev-placeholder ≥32 символов — приложение с ним стартует (документировано как dev-only) |
| CORS | NOT IMPLEMENTED (осознанно) | CORSMiddleware отсутствует. Для API-only backend это restrictive default (браузерный cross-origin запрещён), не уязвимость; при появлении frontend потребуется настройка |
| SQL injection | VERIFIED (безопасно) | все запросы параметризованы (SQLAlchemy Core/ORM); raw SQL только статический в maintenance; LIKE-метасимволы экранируются |
| XSS | VERIFIED (неприменимо к API) | HTML не рендерится, контент — JSON-строки, `nosniff` на всех ответах; XSS — ответственность consumer'а |
| Info leakage | VERIFIED | uniform errors, validation без echo input, traceback только в логи, пароли/хэши/токены/контент не логируются, paste-ответы без owner_id/email |
| Security headers | PARTIALLY VERIFIED | `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`, X-Request-ID — есть; HSTS/CSP нет (для чистого API допустимо; `/docs` отдаёт HTML Swagger UI без CSP — минор) |

**Конкретные найденные проблемы и сценарии (high level):**

1. **Stale-cache private leak (I2, Important).** Сценарий: владелец делает paste public → кто-то читает (кэш заполнен) → владелец меняет на private → в этот момент Redis недоступен/моргнул, post-commit `DEL` глотается с warning → после восстановления Redis anonymous-читатели получают private-контент до TTL (≤ ~330 с). Усугубляется documented stale-repopulation race. Решение: delayed double-delete, версионированные ключи или отказ от кэширования при смене visibility + короткий TTL.
2. **PATCH/DELETE без rate limit (I4).** Аутентифицированный пользователь может в цикле дёргать PATCH: каждый вызов — row lock + outbox-запись → неограниченный рост `outbox_events` (disk) и нагрузка на publisher. Create ограничен 30/мин, writes — нет.
3. **Email enumeration (documented trade-off).** 409 `email_taken` раскрывает существование аккаунта; mitigated rate limit 5/ч/IP. Без email verification неустранимо — честно задокументировано.
4. **Fail-open rate limiting (documented trade-off).** При Redis outage лимиты отключаются полностью — brute force login становится возможен до восстановления Redis. Осознанный выбор availability over strictness, задокументирован.
5. **JWT без revocation (documented).** Украденный токен живёт до 30 мин; refresh/denylist — backlog. Для портфолио приемлемо, задокументировано.
6. **Client IP за proxy (documented).** Без trusted forwarded headers rate limit по IP за reverse proxy будет считать всех одним клиентом (общий bucket на всех). Задокументировано в README.
7. **Log correlation spoofing (минор).** Клиентский `X-Request-ID` принимается без санитизации (`middleware.py:27`); JSON-рендерер экранирует, h11 отвергает невалидные символы заголовков — реальный риск ограничен подменой корреляции в логах.

Критических уязвимостей (обход авторизации, injection, утечка секретов, RCE) не обнаружено.

---

## 9. Тестирование

### 9.1 Фактический состав

- Framework: pytest + pytest-asyncio (auto mode) + httpx `ASGITransport` (реальное ASGI-приложение без сокета). Coverage: pytest-cov.
- **111 тестов: 26 unit + 69 API + 16 worker** (подсчитано по collection).
- **Реальная инфраструктура в тестах:** PostgreSQL (отдельная БД `pastebin_test`, создаётся автоматически, **реальные Alembic-миграции с нуля** — `conftest.py:26-48`), Redis (db 1, flushdb перед каждым тестом). Изоляция: `TRUNCATE ... RESTART IDENTITY CASCADE` autouse перед каждым тестом.
- **Mocks/fakes:** Kafka в API/worker-тестах заменён `CapturingProducer`/`FakeProducer`/`FakeConsumer` на DI seam; Redis outage симулируется `BrokenRedis`; collision — monkeypatch генератора. Это честные seams, не mock всего подряд.
- **Реальный брокер:** 2 интеграционных теста (`tests/worker/test_kafka_integration.py`, marker `kafka`, auto-skip при недоступности) — outbox→broker публикация и duplicate view delivery. **Выполнены на живом брокере: 2 passed.**
- Покрытые области: CRUD, auth (включая tampered/none-alg/expired токены), authorization matrix, cache (hit без SELECT, инвалидация, TTL, private, outage), rate limits (все 4 scope + fail-open), outbox (атомарность, rollback, publish/fail/recover), processor (dedupe, poison→DLQ, systemic error propagation), consumer loop (seek-back, offset ordering), maintenance (cleanup + heartbeat), body limit (chunked), health (ok/degraded/503), pagination/search/validation edge cases.

### 9.2 Результаты запусков (подробности в разделе 17)

- `uv run pytest --cov --cov-report=term`: **111 passed, 19.63s, exit 0. TOTAL coverage 94%** (1252 statements, 79 miss).
- `uv run pytest -m kafka -v`: **2 passed, 109 deselected, exit 0** (реальный брокер).
- Ruff check / format / mypy strict: exit 0.

Покрытие по проблемным модулям: `worker.py` 53% (`amain`/сигналы не покрыты), `analytics/consumer.py` 66% (ветки backoff `run_consumer`), `events/producer.py` 83%. Это ожидаемо: entrypoint и реальные сетевые сценарии тестируются интеграционно/вручную.

### 9.3 Пробелы (честно)

- **Нет тестов конкурентных запросов** (race cache invalidation, concurrent PATCH) — гонки проанализированы только аналитически.
- **Нет нагрузочных тестов**; заявленные p95 < 100 ms (cached) / < 300 ms — **NOT VERIFIED**, не измерялись.
- Нет теста на сценарий I3 (poison + Kafka down → crash worker).
- Нет теста «expired paste нельзя прочитать из кэша после смены visibility» (сценарий I2).
- CI-gate покрытия 85% объявлен в workflow; локально измерено 94% — gate прошёл бы, но сам CI удалённо не запускался.

---

## 10. Docker и инфраструктура

- **Dockerfile — VERIFIED:** multi-stage (uv builder → python:3.12-slim), `uv sync --frozen` (lockfile), non-root `appuser` uid 10001, только `src/`+alembic в образе (`.dockerignore` исключает docs/tests). Сборка выполнена: exit 0.
- **docker-compose.yml — VERIFIED:** 5 сервисов; healthchecks у всех (pg_isready, redis-cli ping, kafka-topics.sh, urllib для api, heartbeat-file mtime <120s для worker); `depends_on: condition: service_healthy` (api ← postgres+redis; worker ← postgres+kafka); `restart: unless-stopped`; volume `pgdata` для персистентности PG; Kafka KRaft с корректными dual listeners (host 29092 / internal 9092). `JWT_SECRET: ${JWT_SECRET:?...}` — compose не стартует без секрета.
- **Порядок старта и graceful shutdown:** api ждёт healthy PG/Redis; worker ждёт healthy Kafka; lifespan закрывает producer/redis/engine (`main.py:50-53`); worker ставит SIGTERM/SIGINT handlers и останавливает loops (`worker.py:76-91`). Миграции — отдельный явный шаг (не auto-run при старте) — правильно для multi-replica.
- **Фактическая проверка запуска по README:** `docker compose up -d --build` → `docker compose run --rm api alembic upgrade head` → health 200 → register/login/create/read/patch/delete/stats — всё воспроизведено (раздел 17). Все 5 контейнеров healthy.
- **Нюансы:** (а) compose `restart: unless-stopped` перезапускает при exit, но **не** при статусе unhealthy — heartbeat-healthcheck worker'а сам по себе рестарт не вызовет (O8); (б) worker не получает `REDIS_URL`/`JWT_SECRET` — и не должен (не использует); (в) dev и test делят один Kafka-брокер — dev-worker потребляет события интеграционных тестов (задокументировано в architecture.md; isolated broker — backlog).

**Вердикт по воспроизводимости: новый разработчик может клонировать и запустить проект документированными командами — VERIFIED локально** (при установленных Docker + uv; команды README точны).

---

## 11. CI/CD и готовность к GitHub

- **Workflow `.github/workflows/ci.yml` — PARTIALLY VERIFIED.** Три job: `quality` (ruff check + format check + mypy), `tests` (services postgres/redis/kafka; миграции up/down/up; `pytest --cov --cov-fail-under=85`), `docker` (build + `compose config --quiet` с ci-only секретом). Конфигурация выглядит корректно и покрывает все локально проверенные команды. **Но: в репозитории 0 коммитов, remote не настроен — workflow никогда не исполнялся на GitHub Actions.** Удалённый прогон (особенно Kafka service container на runner) — NOT VERIFIED.
- Secrets handling: CI использует явный ci-only секрет для compose config; реальных секретов в workflow нет. `.env` git-ignored, `.env.example` присутствует.
- `.gitignore` полный (venv, кеши, coverage, .env, .DS_Store). LICENSE MIT с реальным именем автора (нормально для портфолио).
- README качественный: quickstart, API-примеры, конфигурация, тестирование, known limitations, future work. Документация: 4 дизайн-дока + 10 ADR + learning materials.
- **Что может выглядеть unfinished/unprofessional для внешнего ревьюера:**
  1. **Ноль коммитов** — история разработки отсутствует; для портфолио это заметный минус (нечего смотреть в git log, CI не запускался).
  2. Процессные артефакты в docs: `implementation-plan.md`, iteration-history blockquotes в architecture/api/data-flow («101 tests pass», «audit pass iteration 3»), `learning-notes.md` — следы процесса создания, а не документация продукта. Часть на русском (README ссылается на них как на learning material — осознанный выбор, но внешний ревьюер может счесть шумом).
  3. Рассинхроны документации с кодом (O4) — ревьюер, сверяющий docs с кодом, найдёт их быстро.
  4. `alembic check` падает — если ревьюер запустит, увидит FAILED (I1).
  5. Персональных данных (email, токенов) и явных AI-следов в docs/README не обнаружено (проверено grep).

---

## 12. Производительность и надёжность

**Correctness problems (не оптимизации):**

- I2 (stale cache private leak), I3 (worker crash на DLQ+Kafka outage), I4 (unlimited writes → outbox growth) — см. раздел 14–15.
- Publisher держит DB-транзакцию во время Kafka I/O (`publisher.py:25-39`): батч ≤100 × 5s timeout per send → worst case ~500s открытой транзакции с row locks и занятым connection. При живом, но медленном брокере это блокирует vacuum и удерживает locks. Документировано как accepted (README), но это самый существенный reliability-компромисс. Решение: claim-протокол (пометить claimed → commit → publish → mark published) или уменьшение батча.
- `ensure_topics` бесконечный retry до старта Kafka (O9): maintenance не работает, пока Kafka недоступна; expired rows копятся (корректность не страдает — read-time фильтр).

**Performance observations (не требуют немедленных действий на заявленном масштабе):**

- Dedupe-insert по одному round-trip на событие в батче (`processor.py:66-72`) — до 500 round-trips на батч; executemany/batch insert сократил бы латентность. Корректность не затронута.
- Authenticated GET делает SELECT user даже при cache hit (`users/deps.py:36`) — кэш экономит только paste-запрос. На масштабе допустимо.
- `COUNT(*)` на каждый листинг + offset pagination — документированный выбор, keyset в backlog.
- ILIKE без trigram index — seq scan в пределах owner-строк; допустимо.
- BodySizeLimit буферизует тело каждого запроса (≤1 MiB) в памяти — bounded, допустимо.
- Missing timeouts: у Redis-клиента нет явного socket timeout (дефолты redis-py применяются); при зависшем Redis fail-open может задерживать запросы на дефолтный timeout. Минор.
- Retry policies: publisher/consumer — exponential backoff 1→30s (есть); producer connect cooldown 10s (есть); maintenance — фиксированные 60s (достаточно).
- Resource leaks: не найдено (engine/redis/producer закрываются в lifespan и worker finally).
- Unbounded operations: outbox backlog при долгом Kafka outage (растёт в PG — это by design буфер), `page` без upper bound, PATCH без лимита (I4).

---

## 13. Матрица соответствия требованиям

| Feature | Status | Evidence (file/function) | Problems | Recommendation |
|---|---|---|---|---|
| FastAPI REST API | VERIFIED | `main.py:create_app`, routers; 69 API-тестов; E2E | `/stats` без response_model | Добавить response_model |
| PostgreSQL | VERIFIED | compose postgres:17-alpine; `\d` схема; E2E | — | — |
| SQLAlchemy async | VERIFIED | `db/session.py`, asyncpg, все запросы await | PK Integer в моделях vs BIGINT в БД (I1) | BigInteger в моделях |
| Alembic | PARTIALLY VERIFIED | up/down/up exit 0 на пустой БД | `alembic check` FAILED (drift) | Исправить I1, добавить check в CI |
| Redis cache | VERIFIED | `pastes/cache.py`, тесты cache | stale-repopulation race; visibility-change leak (I2) | delayed double-delete |
| Redis rate limiting | VERIFIED | `core/ratelimit.py` Lua; тесты всех лимитов | PATCH/DELETE без лимита (I4); fail-open (documented) | write rate limit |
| Kafka | VERIFIED | producer/consumer, 2 real-broker теста, E2E view_count | RF=1 (documented); DLQ без reprocessor | RF=3 для prod; DLQ-разбор вручную |
| Transactional Outbox | VERIFIED | `service.py` + `stage_event` одна tx; rollback-тест; publisher recover-тест | long tx during I/O (I5) | claim-протокол |
| Background worker | VERIFIED | `worker.py`, 3 loops, healthy container, heartbeat логи | crash при poison+Kafka down (I3); ensure_topics infinite retry | расширить except; timeout на ensure_topics |
| User registration | VERIFIED | `users/service.py:register`, тесты | email enumeration 409 (documented) | email verification (backlog) |
| JWT authentication | VERIFIED | `core/security.py`, `users/deps.py`; 9 auth-тестов incl. none-alg | нет revocation/refresh (documented) | denylist (backlog) |
| Password hashing | VERIFIED | Argon2id t=3/m=64MiB/p=4 (измерено), threadpool | — | — |
| Ownership & access control | VERIFIED | `pastes/access.py`, 404/403 ordering, негативные тесты | — | — |
| Paste CRUD | VERIFIED | service+router, 16 CRUD-тестов, E2E | — | — |
| Expiration | VERIFIED | SQL read-time filter, cache re-check, тесты expired everywhere | jitter после cap (O1, безопасно) | поправить docstring/cap |
| Caching | VERIFIED | cache-aside, private never cached, outage-тесты | I2 | см. выше |
| Rate limiting | VERIFIED | 4 scope, Lua, Retry-After, fail-open тест | I4 | см. выше |
| Pagination | VERIFIED | offset + COUNT, bounds 1–100, тесты | deep pagination unbounded | keyset (backlog) |
| Search | VERIFIED | owner-scoped ILIKE, escape, тест метасимволов | нет trigram index | допустимо на масштабе |
| Statistics | VERIFIED | analytics_daily + /stats, E2E | нет rate limit/response_model (I7); expired cleanup без events (O3) | лимит + схема |
| Tests | VERIFIED | 111 passed, 94% cov, real PG/Redis, 2 real-Kafka | нет concurrency/load тестов | добавить сценарии I2/I3 |
| Docker | VERIFIED | build exit 0, 5 containers healthy, non-root | unhealthy ≠ auto-restart (O8) | autoheal или fail-fast |
| GitHub Actions | PARTIALLY VERIFIED | `ci.yml` 3 jobs, локальные аналоги прошли | никогда не запускался (0 коммитов, нет remote) | закоммитить, запушить, проверить прогон |
| Documentation | PARTIALLY VERIFIED | README + 4 дока + 10 ADR | рассинхроны (O4), процессные артефакты | актуализировать |
| Load/latency targets (p95) | NOT VERIFIED | заявлены в architecture.md §2.2 | не измерялись | load smoke (backlog) |

---

## 14. Критические проблемы

**Критических проблем (data loss, обход авторизации, injection, утечка секретов, отказ essential functionality) при аудите не обнаружено.** Это результат сплошного чтения кода, негативных тестов и живого E2E, а не презумпция.

Ближайшие к критическим сценарии классифицированы как Important, потому что ограничены по времени/условиям и не теряют данные:

- I2 — confidentiality-окно private-контента ≤ ~330 с при специфических условиях (смена visibility + отказ DEL/race).
- I3 — crash-loop worker при poison + Kafka outage; данные не теряются (offsets не коммитятся), essential CRUD не затронут.

---

## 15. Рекомендуемые улучшения

### Important (надёжность, maintainability, testability)

| # | Severity | Location | Проблема | Последствия | Решение |
|---|---|---|---|---|---|
| I1 | High (maintainability) | `pastes/models.py:46`, `users/models.py:16`, `outbox/models.py:20` vs `alembic/versions/0001_initial.py:22,35`, `0003:23` | PK `Mapped[int]` → Integer в моделях, BIGINT Identity в миграциях; `alembic check` FAILED (exit 255, проверено) | мусорные autogenerate-миграции; невозможен CI-gate консистентности схемы | `mapped_column(BigInteger, primary_key=True, ...)` в моделях; добавить `alembic check` в CI |
| I2 | High (confidentiality, bounded) | `pastes/service.py:92-99,144`, `pastes/cache.py:62-66` | post-commit DEL глотает RedisError; stale-repopulation race; при public→private PATCH возможен stale private-контент для anonymous | утечка private-контента ≤ TTL (~330 с) при Redis blip/race | delayed double-delete; версионирование ключа; при смене visibility — инвалидация с retry; покрыть тестом |
| I3 | Medium-High (reliability) | `analytics/consumer.py:54`, `events/producer.py:14-15`, `analytics/consumer.py:28-29` | `run_consumer` ловит только `SQLAlchemyError`/`KafkaError`; DLQ `send_raw` бросает `KafkaUnavailableError`/`TimeoutError` | crash worker → restart → redelivery → crash-loop при poison+Kafka down | ловить эти типы в loop (backoff) или обернуть dlq_send в best-effort |
| I4 | Medium (abuse/doc mismatch) | `pastes/router.py:64,74`; `docs/data-flow.md:70` | PATCH/DELETE без rate limit; data-flow.md утверждает create-scope limit | неограниченный рост outbox_events, row-lock churn от одного пользователя | write rate limit (отдельный scope); исправить docs |
| I5 | Medium (reliability, documented) | `outbox/publisher.py:25-39` | DB-транзакция открыта во время Kafka I/O (батч ≤100 × 5s) | long transaction, locks, занятый connection при медленном брокере | claim-протокол (claim→commit→publish→mark) или меньший батч |
| I6 | Medium (process) | репозиторий целиком | 0 коммитов, нет remote; CI никогда не исполнялся | внешний ревьюер не видит историю; CI-корректность не доказана | осмысленная история коммитов, push, зелёный прогон CI |
| I7 | Low-Medium | `analytics/router.py:14-15` | /stats без rate limit и response_model | anonymous unbounded нагрузка (2 SQL-запроса на вызов); нетипизированный OpenAPI | read_rate_limit + Pydantic-схема ответа |

### Optional (не обязательно для текущего проекта, усиливают портфолио)

| # | Location | Improvement |
|---|---|---|
| O1 | `pastes/cache.py:14-22` | jitter применяется после cap — docstring «TTL never outlives the paste» неточен (безопасно из-за re-check). Применять cap после jitter или поправить комментарий |
| O2 | `analytics/processor.py:27-37` | `_handle_poison` ретраит детерминированную JSON-валидацию 3× — бессмысленно для одних и тех же байтов; упростить. DLQ-дубликаты при redelivery допустимы, но worth noting |
| O3 | `analytics/maintenance.py:34-40` | expired cleanup не эмитит `paste.deleted` → `deleted_count` считает только пользовательские удаления. Задокументировать семантику или эмитить события |
| O4 | docs | Актуализировать: data-flow §3 (PATCH rate limit), §6 (daily aggregates уже реализованы), api.md §3.10 (`/api/v1/health`), architecture.md диаграмма (worker↛Redis) |
| O5 | docs/ | Убрать/переместить процессные артефакты (implementation-plan, iteration blockquotes) из продуктовой документации перед публикацией |
| O6 | `analytics/processor.py:66-72` | batch dedupe-insert вместо per-record round-trips (perf) |
| O7 | `users/deps.py:36` | кэш user-резолва или JWT-only fast path для cache hit (perf, осторожно с deleted-user semantics) |
| O8 | compose worker | unhealthy не вызывает restart в plain compose; autoheal-sidecar или fail-fast при stale heartbeat |
| O9 | `worker.py:28-53` | ensure_topics infinite retry блокирует maintenance; ограничить попытки/стартовать loops параллельно |
| O10 | tests | concurrency-тесты (cache race, concurrent PATCH), сценарии I2/I3, load smoke для p95-заявлений |
| O11 | security backlog | refresh tokens + denylist, email verification, trusted proxy headers, CORS при появлении frontend, CSP для /docs |
| O12 | infra | isolated Kafka для тестов (dev-worker потребляет тестовые события — задокументировано), RF=3 для prod-демо |

---

## 16. Финальный вердикт (с позиции Junior Python Backend portfolio)

1. **Связная архитектура?** Да. Модульный монолит с явными правилами зависимостей, двумя процессами, единственным distributed-паттерном (outbox) по делу. Слои соблюдаются почти везде (исключение — SQL прямо в `/stats` хендлере).
2. **Технически корректна ли реализация?** В основном да, подтверждено 111 тестами, 94% покрытием и живым E2E. Найденные дефекты — пограничные сценарии (I2, I3), drift схемы (I1) и пропущенный write rate limit (I4), а не поломанная базовая функциональность.
3. **Технологии обоснованы?** Да, и это редкость: каждый выбор задокументирован с «why not alternative» (ADR, architecture.md §6), отказ от Celery/K8s/Schema Registry аргументирован. Kafka — единственная «тяжёлая» технология, и она решает реальную dual-write проблему, а не добавлена для галочки.
4. **Kafka genuinely integrated?** Да: реальные топики/producer/consumer/group/offsets/DLQ, проверено на живом брокере и E2E. При этом система честно деградирует без Kafka — правильная роль брокера.
5. **Redis/PostgreSQL responsibilities разделены?** Да: PG — source of truth (включая outbox и dedupe), Redis — только rebuildable cache + counters, fail-open. Private не кэшируется. Единственное пятно — I2.
6. **Безопасно ли для публичной демонстрации?** Да, с оговорками: критических уязвимостей нет, trade-offs (fail-open, enumeration, no revocation) задокументированы. I2 стоит исправить до публикации или явно задокументировать сценарий.
7. **Может ли ревьюер воспроизвести локально?** Да — VERIFIED: команды README точны, все 5 контейнеров поднимаются healthy, E2E проходит. Требуется только Docker + uv и `cp .env.example .env`.
8. **Что раскритиковал бы Senior на code review?** (а) `alembic check` падает — схема и модели разъехались; (б) worker падает на необрабатываемых типах исключений из DLQ-пути; (в) DEL кэша глотает ошибки без компенсации при смене visibility; (г) PATCH/DELETE без лимита при задокументированном обратном; (д) транзакция publisher'а живёт через сетевой I/O; (е) `session.commit()` внутри auth-зависимости — неочевидный контракт; (ж) docs местами описывают несуществующее поведение.
9. **Вопросы интервьюера по этой реализации:** Почему outbox, а не прямой publish? Что будет при crash между ack и commit? Почему offsets коммитятся после DB commit и что гарантирует dedupe? Exactly-once vs at-least-once — что именно здесь гарантируется? Почему private не кэшируется и какая гонка остаётся? Зачем Lua для rate limit? Почему Argon2 в threadpool? Как read-time expiration защищает от cleanup lag? Почему `FOR UPDATE SKIP LOCKED`? Что произойдёт при Redis outage / Kafka outage / PG outage? Почему HS256, а не RS256? Зачем `expire_on_commit=False`?
10. **Что исправить до публикации:** I1 (модели BigInteger + `alembic check` в CI), I3 (типы исключений consumer loop), I4 (write rate limit + docs), I2 (хотя бы документировать сценарий, лучше delayed double-delete), O4 (актуализировать docs), I6 (коммиты + зелёный CI). Остальное — по желанию.

**Общая оценка.** Это сильный Junior-портфолио проект: инженерная дисциплина (тесты рядом с кодом, реальные миграции в тестах, ADR, честные known limitations, CI-конфигурация, non-root Docker) заметно выше типичного уровня. Kafka/Redis/PG интегрированы по делу и проверены на живой инфраструктуре. Слабые места — не «декоративность» технологий, а несколько непроверенных пограничных сценариев надёжности, drift модели/схемы и рассинхрон части документации. После исправления I1–I4 и фактического прогона CI проект готов к публичной демонстрации. Числовых оценок не выставляю; статусы и evidence выше говорят сами за себя.

---

## 17. Выполненные команды и фактические результаты

Все команды выполнены в ходе аудита (2026-12-16) на macOS arm64, Python 3.12.16, uv 0.13.10. Docker Desktop был запущен командой `open -a Docker`. Инфраструктура поднималась через compose; секреты из `.env` не читались и не выводились.

| # | Команда | Executed | Exit | Результат |
|---|---|---|---|---|
| 1 | `uv run ruff check .` | да | 0 | All checks passed |
| 2 | `uv run ruff format --check .` | да | 0 | 102 files already formatted |
| 3 | `uv run mypy` | да | 0 | Success: no issues found in 51 source files (strict) |
| 4 | `docker compose config --quiet` | да | 0 | конфигурация валидна |
| 5 | `docker compose up -d postgres redis kafka` | да | 0 | все 3 контейнера healthy |
| 6 | `uv run pytest --cov --cov-report=term` | да | 0 | **111 passed in 19.63s**; TOTAL coverage **94%** (1252 stmts / 79 miss) |
| 7 | `uv run pytest -m kafka -v` | да | 0 | **2 passed** на реальном брокере (109 deselected) |
| 8 | `psql CREATE DATABASE pastebin_audit` + `uv run alembic upgrade head && uv run alembic downgrade base && uv run alembic upgrade head` (DATABASE_URL → pastebin_audit) | да | 0 | полный цикл миграций с нуля успешен |
| 9 | `uv run alembic check` | да | **255** | **FAILED:** modify_type BIGINT→Integer на `users.id`, `pastes.id`, `outbox_events.id` (finding I1) |
| 10 | `psql \d pastes`, `\d outbox_events` (на pastebin_audit) | да | 0 | фактическая схема снята (раздел 4.1): BIGINT identity, все CHECK/UNIQUE/FK/partial indexes на месте |
| 11 | `docker compose build api` | да | 0 | образ собран (multi-stage, uv frozen) |
| 12 | `docker compose up -d api worker` | да | 0 | все 5 контейнеров Up (healthy) |
| 13 | `docker compose run --rm api alembic upgrade head` | да | 0 | миграции применены (БД уже на head) |
| 14 | `curl /api/v1/health` | да | HTTP 200 | `{"status":"ok","checks":{"postgres":"ok","redis":"ok"},"degraded":false}` |
| 15 | E2E: register → login → create → GET → PATCH → 3×GET → stats → DELETE → GET | да | 201/200/200/200/204/404 | `view_count=4` в БД после 4 GET; outbox `paste.created`/`paste.updated` published=t; worker логи `outbox_published`/`events_processed`/`worker_heartbeat`; stats 200 |
| 16 | `uv run python -c` (argon2 params + версии) | да | 0 | Argon2id t=3 m=65536 p=4; pyjwt 2.15.1, fastapi 0.168.1, sqlalchemy 2.1.10, aiokafka 0.15.0, redis 8.2.1 |
| 17 | `pytest --collect-only` по каталогам | да | 0 | unit 26 + api 69 + worker 16 = 111 |
| 18 | Cleanup: `DROP DATABASE pastebin_audit`, удаление audit-пользователя | да | 0 | scratch-артефакты аудита удалены |

**Не выполнено / не проверено (с причинами):**

- **Удалённый прогон GitHub Actions** — в репозитории нет коммитов и remote; workflow статически инспектирован, локальные аналоги всех его шагов выполнены (кроме `alembic check`, которого в CI нет). Статус: NOT VERIFIED.
- **`uv sync --frozen` отдельной командой** — не запускался явно; `uv run` неявно синхронизирует окружение по lockfile (все команды выше использовали именно его).
- **Нагрузочное тестирование / p95-латентность** — не проводилось; заявленные таргеты NOT VERIFIED.
- **Отдельная сборка worker-образа** — не нужна: worker использует тот же образ, что и api (проверено compose-конфигом и запуском).
- **Поведение при реальных outage Kafka/Redis/PG в живом стеке** — проверено тестами с фейками/заглушками и анализом кода, но не хаос-экспериментами на живом стеке (сценарий I3 выявлен анализом кода, не воспроизведён вживую).
- **Чтение `.env` и реальных секретов** — намеренно не выполнялось (правило аудита); использован `.env.example`.

**Состояние среды после аудита:** все 5 контейнеров оставлены запущенными (healthy); scratch-БД `pastebin_audit` и тестовый audit-пользователь удалены. Исходные файлы не изменялись; создан только этот отчёт.
