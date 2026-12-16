# Final Fix Report — Pastebin Backend

**Дата:** 2026-12-16
**Основание:** findings I1–I4 и разделы 2–8 задания после технического аудита (`docs/TECHNICAL_AUDIT_REPORT.md`).
**Объём:** только обоснованные исправления корректности; архитектура модульного монолита сохранена, новые зависимости не добавлены, публичный API не изменён (кроме добавления rate limit на writes — исправление дефекта). Коммиты не создавались.

---

## 1. Summary of changes

| Issue | Статус | Суть исправления |
|---|---|---|
| I1 — model/migration drift (§2) | **FIXED** | PK моделей объявлены `BigInteger + Identity(always=False)` как в миграциях; новая миграция не потребовалась; `alembic check` чистый |
| I2 — stale cache confidentiality (§3) | **FIXED** | Каждый cache hit ре-авторизуется против БД (лёгкий SELECT visibility/owner_id с фильтром непросроченности по часам БД); устаревшая запись не может выдать private/deleted/expired paste |
| I3 — consumer DLQ failure handling (§4) | **FIXED** | `RECOVERABLE_BATCH_ERRORS` включает `KafkaUnavailableError`/`TimeoutError`/`OSError`; при отказе DLQ — seek на начало пачки, offsets не коммитятся, backoff 1→30 с; worker не падает |
| Event schema compatibility (§5) | **FIXED** | Валидация `event_type` (supported set), `schema_version == 1`, payload по типизированной модели; невалидные/неподдерживаемые → DLQ, никогда не помечаются processed |
| I4 — write rate limiting (§6) | **FIXED** | Scope `write`: 60/мин на user, общий bucket PATCH+DELETE, существующий Lua-limiter, fail-open сохранён |
| Time consistency (§7) | **FIXED** | Решение о выдаче из кэша принимает БД (`now()` в SQL-фильтре); app-clock проверка payload убрана; TTL строго обрезается по остатку жизни **после** jitter |
| Outbox publisher (§8) | **VERIFIED, NOT REDESIGNED** (по заданию) | Транзакция/recovery корректны, batch ≤ 100 и таймауты 5 с ограничены; trade-off задокументирован; claim-протокол не вводился |

**Итог проверок:** 130 тестов passed (было 111, +19 новых), покрытие **95%** (измерено), 2 real-broker Kafka-теста passed, Ruff lint/format и mypy strict чистые, `alembic check` exit 0, все 5 контейнеров healthy, E2E на живом стеке воспроизведён включая сценарий I2.

---

## 2. Exact files modified

**Исходный код (11 файлов):**

| Файл | Изменение |
|---|---|
| `src/pastebin/users/models.py` | PK: `BigInteger, Identity(always=False)` |
| `src/pastebin/pastes/models.py` | PK: `BigInteger, Identity(always=False)` |
| `src/pastebin/outbox/models.py` | PK: `BigInteger, Identity(always=False)` |
| `src/pastebin/pastes/repository.py` | Новый метод `get_access_info(public_id)` — лёгкий авторитетный SELECT (visibility, owner_id) с SQL-фильтром непросроченности; контент не выбирается |
| `src/pastebin/pastes/service.py` | `get()`: cache hit ре-авторизуется через `get_access_info`; private/missing/expired → удаление stale-записи и DB path; убрана app-clock проверка `is_expired` на hit |
| `src/pastebin/pastes/cache.py` | `cache_ttl_seconds`: jitter применяется до cap, `TTL = min(base + jitter, remaining)` — кэш никогда не переживает пасту |
| `src/pastebin/pastes/deps.py` | Новая зависимость `write_rate_limit` (scope `write`, user id, 60/60 с) |
| `src/pastebin/pastes/router.py` | `dependencies=[Depends(write_rate_limit)]` на PATCH и DELETE |
| `src/pastebin/events/schemas.py` | `SUPPORTED_EVENT_TYPES`, `PAYLOAD_MODELS` |
| `src/pastebin/analytics/processor.py` | Валидация type/schema_version/payload; poison (включая unsupported) → сразу DLQ, без in-process повторов детерминированных сбоев; удалён `_handle_poison` |
| `src/pastebin/analytics/consumer.py` | `RECOVERABLE_BATCH_ERRORS = (SQLAlchemyError, KafkaError, KafkaUnavailableError, TimeoutError, OSError)`; seek-back + raise при любом из них в `consume_batch`; тот же tuple в `run_consumer` вместо узкого except |

**Тесты (8 файлов):**

| Файл | Изменение |
|---|---|
| `tests/conftest.py` | `query_counter` дополнительно пишет тексты SELECT-ов |
| `tests/helpers.py` | Общие `FakeConsumer` (с `await asyncio.sleep(0)` в `getmany`), `DlqProducer` (переключаемый отказ `send_raw`) |
| `tests/api/test_cache.py` | `test_second_read_served_from_cache`: ожидание изменено с 0 SELECT на 1 лёгкий SELECT без content — прямое следствие исправления I2 (кэш по-прежнему экономит передачу контента) |
| `tests/api/test_cache_confidentiality.py` | **Новый**, 6 regression-тестов I2 |
| `tests/api/test_rate_limits.py` | +3 теста write-лимита |
| `tests/unit/test_cache_ttl.py` | +1 тест: jitter не превышает остаток жизни |
| `tests/worker/test_consumer_recovery.py` | **Новый**, 4 regression-теста I3 |
| `tests/worker/test_schema_validation.py` | **Новый**, 5 тестов валидации схемы |

**Документация (9 файлов):** `README.md`, `docs/api.md`, `docs/data-flow.md`, `docs/architecture.md`, `docs/database.md`, `docs/decisions/0005-redis-cache-aside-and-rate-limiting.md`, `docs/decisions/0007-kafka-topics-and-idempotent-consumers.md`, `docs/kafka-explained.md`, `docs/interview-preparation.md` (только затронутые Q&A).

Ни один существующий тест не удалён и не ослаблен; единственное изменённое ожидание (`test_second_read_served_from_cache`) отражает намеренное изменение поведения, требуемое исправлением I2, и усилено проверкой, что контент из БД не выбирается.

---

## 3. Problems fixed — детали и обоснования

### I1 — model/migration consistency (§2) — FIXED

Миграции создают `BIGINT GENERATED BY DEFAULT AS IDENTITY`, модели выводили `Integer` из `Mapped[int]`. Исправление — явный `BigInteger + Identity(always=False)` в трёх моделях. **Новая миграция не нужна**: реальная схема БД уже BIGINT (подтверждено `\d` при аудите), меняется только метаданные моделей. Начальные миграции не переписывались. Проверено: `alembic upgrade head` + `alembic check` на существующей `pastebin_test` и на пустой `pastebin_fixcheck` — оба exit 0, «No new upgrade operations detected».

### I2 — cache confidentiality (§3) — FIXED

**Проанализированные гонки:** public→private и unlisted→private при отказе post-commit `DEL` (RedisError глотается); public→deleted при отказе `DEL`; stale-repopulation (читатель кладёт старое значение после DEL); рассинхрон app/DB часов на cached payload.

**Выбранное решение:** авторитетная проверка в БД на каждом cache hit — `get_access_info` выбирает только `visibility, owner_id` по UNIQUE-индексу `public_id` с фильтром `expires_at IS NULL OR expires_at > now()`. Если строки нет (удалена/просрочена) или она private — stale-запись удаляется, запрос идёт по DB path (owner получает свежие данные, остальные 404). Это единственное простое решение, дающее гарантию при **любом** состоянии кэша: catching ошибок и delayed double-delete сами по себе гарантию не дают (окно между двумя delete всё равно существует).

**Performance trade-off (честно):** cache hit теперь стоит один лёгкий индексный SELECT вместо нуля. Кэш по-прежнему экономит главное — передачу контента до 512 KiB и сборку DTO из строки БД; p95-выигрыш сохраняется, но «hit без обращения к БД» больше не заявляется. Корректность конфиденциальности важнее максимизации hit performance (прямое требование задания). Остаточное окно между проверкой и ответом — микросекунды, неотличимо от обычного DB-read и неустранимо без блокировок; это не «stale cache bypass».

**Regression-тесты (6):** public→private с отказом инвалидации (anonymous 404, stranger 404, owner 200 fresh); unlisted→private с отказом инвалидации; deleted со stale-записью; stale-repopulation private; stale-repopulation deleted; DB-clock авторитетнее cached payload. Плюс обновлённый тест нормального кэш-поведения и весь существующий cache-набор (8 тестов) — passed.

### I3 — consumer/DLQ failure handling (§4) — FIXED

`KafkaUnavailableError` наследуется от `Exception` (не `KafkaError`), `asyncio.TimeoutError` — тоже вне старого except. Отказ `send_raw` при отправке poison в DLQ ронял `run_consumer` → crash процесса. Теперь: единый tuple `RECOVERABLE_BATCH_ERRORS`; `consume_batch` при любом из них делает `seek` на начало каждой партиции пачки и re-raise **без** commit offsets; `run_consumer` ловит tuple и делает exponential backoff 1→30 с. Семантика at-least-once сохранена: ни одно сообщение пачки (включая валидные «соседи» poison) не подтверждается до обработки всей пачки; после восстановления Kafka пачка приходит повторно, дедупликация защищает эффекты. Exactly-once delivery не заявляется.

**Тесты (4):** отказ DLQ → seek-back + committed=0; восстановление → DLQ доставлен + committed=1; смешанная пачка (poison + валидный view) при отказе DLQ → view_count=0, ничего не подтверждено, после восстановления view_count=1; `run_consumer` переживает outage и восстанавливается без падения (реальный цикл с backoff).

### Event schema compatibility (§5) — FIXED

`process_records` теперь: (1) парсит envelope; (2) проверяет `event_type ∈ SUPPORTED_EVENT_TYPES` и `schema_version == SCHEMA_VERSION`; (3) валидирует payload типизированной моделью (`PAYLOAD_MODELS`). Любое нарушение → `dlq_send` с причиной, запись **не** попадает в `processed_events` и не влияет на счётчики. Отказ самой DLQ-отправки propagate-ится как системный сбой (I3) → offsets не коммитятся. Поддерживаемые типы (`paste.created/updated/deleted/viewed`) работают как раньше. Детерминированные poison-сбои отправляются в DLQ сразу — бессмысленные 3 повтора одних и тех же байтов удалены (заодно закрыт audit O2).

**Тесты (5):** unknown type → DLQ, processed_events пуст, analytics_daily пуст; schema_version=2 → DLQ; malformed payload (viewed без viewer_id) → DLQ; unsupported через `consume_batch` → offset коммитится только после успешной DLQ-изоляции; unsupported + отказ DLQ → seek-back, committed=0. Дубликаты поддержанных событий по-прежнему считаются один раз (существующие тесты passed).

### I4 — write rate limiting (§6) — FIXED

`write_rate_limit` переиспользует существующий `RateLimiter.hit` (Lua INCR+EXPIRE): scope `write`, identity = user id, 60 запросов/60 с, общий bucket для PATCH и DELETE. Лимиты register/login/create/read не изменены. Fail-open при Redis outage сохранён автоматически (тот же механизм, покрыт существующим тестом). 429 + Retry-After — как у остальных scope. Документация (api.md §3.6/3.7/§4, data-flow.md §3, ADR-0005, README) приведена в соответствие; прежнее ложное утверждение data-flow о «create-scope bucket» для PATCH устранено.

**Тесты (3):** 60 PATCH → 200, 61-й → 429 + Retry-After; общий bucket (60 PATCH затем DELETE → 429); DELETE в пределах лимита → 204.

### Time consistency (§7) — FIXED

Решение «выдать из кэша или нет» теперь целиком принимает БД: SQL-фильтр `expires_at > now()` в `get_access_info` использует часы БД, app-clock проверка cached payload удалена. Рассинхрон часов больше не может привести к выдаче просроченной пасты из кэша (и не мог к выдаче private — см. I2). TTL дополнительно строго обрезается по остатку жизни после jitter (`min(base + jitter, remaining)`) — docstring «TTL never outlives the paste» теперь истинен. Политики истечения (10m/1h/1d/1w/never) не изменены. Сложная инфраструктура синхронизации времени не вводилась.

**Тест:** `test_db_clock_authoritative_over_cached_payload` — cached payload заявляет будущее истечение, строка в БД просрочена → 404. Плюс существующие тесты expired everywhere и TTL-cap.

### Outbox publisher (§8) — VERIFIED, без редизайна

Инспектировано: одна транзакция {claim `FOR UPDATE SKIP LOCKED LIMIT 100` → sequential `send_reliable` (acks=all, idempotent producer) → `mark_published` → COMMIT}; crash между ack и commit → republish (тесты `test_publish_failure_keeps_rows_pending_then_recovers`, real-broker тест — passed). Batch ограничен 100, таймаут отправки 5 с (`request_timeout_ms=5000` + `wait_for` 5 с), backoff 1→30 с. Worst case длительности транзакции ≈ batch × timeout (~500 с при медленном живом брокере) — известный принятый trade-off, задокументирован в README (known limitations), `docs/database.md §5`, `docs/kafka-explained.md §8`. Claim/lease-протокол **не** вводился: дополнительная state/concurrency-сложность не оправдана локальным portfolio-масштабом (прямое указание задания).

---

## 4. Architectural decisions and reasoning

1. **Authoritative DB check вместо versioned keys / delayed double-delete.** Версионирование ключей всё равно требует чтения версии из БД (та же цена), delayed double-delete не даёт абсолютной гарантии. Один лёгкий SELECT — минимальная сложность с гарантией. Repository-слой сохранён (`get_access_info` рядом с остальными запросами), сервис по-прежнему владеет бизнес-правилами.
2. **Единый tuple recoverable-ошибок вместо точечных except.** DLQ-путь и DB-путь имеют одинаковую политику (seek-back, no commit, backoff) — один tuple исключает повторение дыр в обработке.
3. **Poison = детерминированный сбой → сразу DLQ.** Повторы имеют смысл только для транзиентных сбоев; они остались на уровне цикла (backoff). Unsupported type/version/payload никогда не маркируются processed — требование §5.
4. **Write-лимит как отдельный scope, а не общий с create.** Create (30/мин) и writes (60/мин) — разные профили нагрузки; переиспользован существующий limiter без новой подсистемы.
5. **Никаких новых зависимостей, фреймворков, брокеров; публичные контракты API сохранены** (добавлен только 429 на writes — исправление дефекта).

---

## 5. Tests added (19 новых, всего 130)

| Файл | Тесты | Покрывает |
|---|---|---|
| `tests/api/test_cache_confidentiality.py` | 6 | I2: failed invalidation (public/unlisted→private, deleted), stale repopulation (private, deleted), DB clock skew |
| `tests/worker/test_consumer_recovery.py` | 4 | I3: DLQ failure seek-back/no-commit, recovery, mixed batch no partial ack, loop survival + recovery |
| `tests/worker/test_schema_validation.py` | 5 | §5: unknown type, unsupported version, malformed payload, offset-after-DLQ, DLQ-failure-no-commit |
| `tests/api/test_rate_limits.py` | +3 | I4: PATCH allowed/rejected, shared bucket with DELETE, DELETE allowed |
| `tests/unit/test_cache_ttl.py` | +1 | §7: jitter never exceeds remaining lifetime |

Все 19 фактически выполнены и прошли. Категории: unit 27, API 78, worker 25 (подсчитано по collection).

---

## 6. Exact commands executed and results

Все команды выполнены в этой сессии (macOS arm64, Python 3.12.16, uv 0.13.10; Docker Desktop поднят через `open -a Docker`, инфраструктура — `docker compose up -d postgres redis kafka`, все healthy).

| # | Команда | Exit | Результат |
|---|---|---|---|
| 1 | `DATABASE_URL=…pastebin_test uv run alembic upgrade head && uv run alembic check` | 0 | No new upgrade operations detected (после фикса I1) |
| 2 | `CREATE DATABASE pastebin_fixcheck` + `uv run alembic upgrade head` + `uv run alembic check` (на пустой БД) | 0 | миграции с нуля + check чистый |
| 3 | `uv run pytest tests/api/test_cache.py tests/api/test_cache_confidentiality.py -v` | 0 | 14 passed |
| 4 | `uv run pytest tests/worker -v` (первый прогон) | — | **завис**: новый `FakeConsumer.getmany` не отдавал управление event loop → tight loop в тесте цикла; прогон остановлен, в фикстуру добавлен `await asyncio.sleep(0)` (проблема тестового fake, не продуктового кода) |
| 5 | `uv run pytest tests/worker -v` (повторно) | 0 | 25 passed за 4.69 s (включая 2 real-broker) |
| 6 | `uv run ruff check .` | 1→0 | 2 ошибки в новом коде (порядок импортов, длина строки) → `ruff check --fix` + `ruff format` → All checks passed |
| 7 | `uv run ruff format --check .` | 0 | 106 files already formatted |
| 8 | `uv run mypy` | 0 | Success: no issues found in 51 source files (strict) |
| 9 | `uv run pytest --cov --cov-report=term` | 0 | **130 passed**, TOTAL **95%** (1261 stmts / 66 miss) |
| 10 | `docker compose build api` | 0 | образ пересобран с новым кодом |
| 11 | `docker compose up -d api worker` | 0 | все 5 контейнеров Up (healthy) |
| 12 | `docker compose run --rm api alembic upgrade head` | 0 | миграции применены |
| 13 | `docker compose config --quiet` | 0 | конфигурация валидна |
| 14 | E2E curl: health → register → login → create(public) → GET → PATCH(private) → GET anon/owner → 3×GET owner → DELETE → GET → stats | 0 | 200/201/200/200/**404 anon**/**200 owner**/204/404/200; Redis-ключ существовал до PATCH; `view_count=5` в БД после 5 GET (worker-пайплайн жив); сценарий I2 подтверждён на живом стеке |
| 15 | `uv run pytest --cov --cov-report=term` (финальный) | 0 | **130 passed in 23.82 s**, 95% |
| 16 | `uv run pytest -m kafka -v` (финальный) | 0 | **2 passed**, 128 deselected (реальный брокер) |
| 17 | `uv run pytest --collect-only` по каталогам | 0 | unit 27 + api 78 + worker 25 = 130 |
| 18 | Cleanup: `DROP DATABASE pastebin_fixcheck`, удаление fixcheck-пользователя | 0 | scratch-артефакты удалены |

Секреты из `.env` не читались и не выводились. Коммиты/пуши не выполнялись.

---

## 7. Test count and coverage

- **130 тестов, все passed** (измерено, не оценено): 27 unit + 78 API + 25 worker.
- **Покрытие 95%** (1261 statements, 66 miss; pytest-cov, реальные PostgreSQL и Redis в тестах, Kafka — real broker для 2 интеграционных тестов, fake на DI seam для остальных).
- Проблемные модули: `worker.py` 53% (entrypoint `amain`/сигналы не покрыты юнит-тестами), `analytics/consumer.py` — ветки backoff покрыты новыми тестами; `pastes/repository.py` и `pastes/service.py` ≈100%.
- CI-gate `--cov-fail-under=85` локально прошёл бы (95 ≥ 85); сам CI удалённо не запускался.

---

## 8. Remaining known limitations (честно)

1. **Outbox publisher держит транзакцию во время Kafka I/O** (batch ≤ 100, 5 с таймаут) — принято осознанно, claim-протокол не вводился по заданию; задокументировано.
2. **Stale content/metadata в кэше ≤ TTL (300 с)** из-за repopulation race — конфиденциальность защищена (I2), свежесть контента — нет; delayed double-delete остаётся freshness-оптимизацией в backlog.
3. **Cache hit стоит один лёгкий SELECT** — осознанная цена гарантии (раздел 3, I2).
4. **RF=1, один брокер**: потеря брокера теряет необработанные in-topic события (CRUD восстановим из outbox); DLQ разбирается вручную; dev и тесты делят брокер.
5. **Access-only JWT** (30 мин, без revocation/refresh); email enumeration через 409; fail-open rate limits при Redis outage; client IP без trusted proxy headers; offset pagination; ILIKE без trigram index — всё задокументировано в README, не менялось.
6. **`/stats` без rate limit и response_model** (audit I7) — вне объёма этого задания, осталось как есть.
7. **Нет конкурентных и нагрузочных тестов**; p95-таргеты не измерялись.
8. **Репозиторий без коммитов и remote** — CI конфигурация существует, но удалённый прогон не состоялся (коммиты запрещены заданием).

---

## 9. Anything that could not be verified

- **Удалённый прогон GitHub Actions** — нет коммитов/remote; создавать их запрещено заданием. Все локальные аналоги шагов CI выполнены (lint, format, mypy, миграции up/down/up при аудите, pytest с coverage gate, docker build, compose config).
- **Нагрузочные характеристики (p95 < 100/300 мс)** — не измерялись; заявлены как таргеты, не как факт.
- **Настоящие конкурентные гонки в живом multi-process стеке** — воспроизведены детерминированными симуляциями в тестах (stale repopulation, отказ инвалидации), не хаос-экспериментами.
- **Реальный outage Redis/Kafka во время живого E2E** — покрыто тестами с заглушками и анализом кода; живые outage-эксперименты не проводились.
- **Поведение при экстремально медленном Kafka-брокере** (worst case ~500 с транзакции publisher) — аналитическая оценка по коду, не эксперимент.

---

## Статусы по разделам задания (итог)

| Раздел | Статус |
|---|---|
| §2 I1 model/migration consistency | **FIXED** (проверено `alembic check` на существующей и пустой БД) |
| §3 I2 cache confidentiality | **FIXED** (6 regression-тестов + живой E2E) |
| §4 I3 consumer/DLQ handling | **FIXED** (4 regression-теста, at-least-once сохранён) |
| §5 event schema compatibility | **FIXED** (5 тестов, unsupported никогда не processed) |
| §6 I4 write rate limiting | **FIXED** (3 теста, docs обновлены) |
| §7 time consistency | **FIXED** (DB clock авторитетен, TTL strict cap, тест skew) |
| §8 outbox publisher | **VERIFIED, NOT REDESIGNED** (корректность подтверждена тестами, trade-off задокументирован) |
| §9 testing/verification | **DONE** (все команды выполнены, результаты выше) |
| §10 documentation | **DONE** (9 файлов, только затронутые разделы) |
