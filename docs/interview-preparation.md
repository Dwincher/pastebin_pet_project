# Подготовка к собеседованию: 120 вопросов по этому проекту

Все вопросы привязаны к реальной реализации. Ответы краткие, но полные; пути к
коду указаны для каждого блока. Формат: вопрос → ответ → где смотреть.

---

## 1. Python и асинхронное программирование (30)

**1. Почему Argon2-хеширование пришлось вынести в threadpool?**
Argon2id намеренно дорогой (~50–100 мс CPU при m=64 MiB). Синхронный вызов внутри
`async def` блокирует event loop: все параллельные запросы ждут. Обёртки
`hash_password_async`/`verify_password_async` выполняют работу через
`anyio.to_thread.run_sync`. → `src/pastebin/core/security.py`, `users/service.py`.

**2. Что такое event loop и что будет, если вызвать `time.sleep(1)` в async-эндпоинте?**
Event loop — однопоточный планировщик корутин, переключающий их на `await`.
`time.sleep` не отдаёт управление: весь сервер стоит 1 секунду. Нужно
`await asyncio.sleep(1)` или threadpool для блокирующей работы.

**3. Чем отличается `async def` эндпоинт от обычного `def` в FastAPI?**
`async def` исполняется в event loop; обычный `def` FastAPI автоматически уносит в
threadpool, чтобы не блокировать loop. Наши эндпоинты async, потому что вся работа
I/O-bound (asyncpg, redis, aiokafka); CPU-bound Argon2 вынесен вручную.

**4. Что делает `await` и почему это «кооперативная» многозадачность?**
`await` приостанавливает корутину до готовности awaitable и отдаёт управление loop.
Переключение происходит только в точках await — корутина не может быть вытеснена
посреди вычисления, в отличие от потоков.

**5. Зачем SQLAlchemy async использует greenlet?**
Ядро ORM синхронное; async-фасад прячет блокирующие вызовы в greenlet
(`greenlet_spawn`), который переключается на loop при I/O. Обращение к «протухшему»
атрибуту вне greenlet-контекста бросает MissingGreenlet — поэтому
`expire_on_commit=False`. → `db/session.py`.

**6. Почему `expire_on_commit=False`?**
По умолчанию после commit атрибуты ORM-объекта помечаются expired и следующий доступ
делает SELECT. В async это требует greenlet и лишнего запроса; нам нужен DTO сразу
после коммита. Отключаем expiry и строим `PasteRead.model_validate(paste)`.
→ `db/session.py`, `pastes/service.py`.

**7. Почему сессия создаётся на каждый запрос, а не одна общая?**
AsyncSession не потокобезопасна и хранит identity map/транзакционное состояние.
Общая сессия смешала бы транзакции разных запросов. Dependency `get_session`
открывает сессию и закрывает её после ответа. → `db/session.py`.

**8. Что гарантирует `async with session.begin():`?**
Явная транзакция: commit при нормальном выходе, rollback при любом исключении.
В сервисе это единственная граница записи: роутер и репозиторий не коммитят.
→ `pastes/service.py`, `users/service.py`.

**9. Что такое autobegin и какую ошибку он вызвал в нашем коде?**
Первый SQL-запрос неявно открывает транзакцию. Auth-dependency делала SELECT,
затем сервис вызывал `session.begin()` → «A transaction is already begun».
Фикс: зависимость завершает read-транзакцию (`await session.commit()`).
→ `users/deps.py::_resolve_user`.

**10. Как устроен worker и что будет, если один из циклов упадёт?**
`asyncio.gather` трёх циклов: publisher, consumer, maintenance. Исключение в одном
пробрасывается из gather → процесс завершается → `restart: unless-stopped`
поднимает контейнер. Fail-fast вместо «зомби-воркера». → `worker.py`.

**11. Как реализовано graceful shutdown воркера?**
Обработчики SIGTERM/SIGINT выставляют `asyncio.Event`; циклы проверяют его и спят
через `wait_or_stop(stop, delay)` = `wait_for(stop.wait(), timeout)`. Финально:
`consumer.stop()`, `producer.stop()`, `engine.dispose()`. → `worker.py`,
`outbox/publisher.py`.

**12. Зачем `asyncio.wait_for` вокруг старта Kafka-продюсера?**
`AIOKafkaProducer.start()` при недоступном брокере может ретраить долго. Таймаут 3 с
не даёт API зависнуть; после неудачи — cooldown 10 с. → `events/producer.py`.

**13. Зачем Lock и double-check в `_ensure_started`?**
Параллельные запросы могут одновременно решить «продюсер не запущен». Lock
сериализует старт; повторная проверка внутри lock не даёт создать второй продюсер.
→ `events/producer.py`.

**14. Зачем cooldown после неудачного подключения к Kafka?**
Без него каждый запрос пытался бы стартовать продюсера (3 с таймаут) — лавина
попыток. Cooldown 10 с: события просмотров дропаются с логом, CRUD не страдает.

**15. Когда исполняются BackgroundTasks и почему просмотры не тормозят ответ?**
После отправки ответа клиенту, в том же запросном контексте. `emit_view_event`
публикует `paste.viewed` best-effort; клиент уже получил 200. → `pastes/router.py`,
`pastes/events.py`.

**16. Почему request_id хранится в contextvars, а не в глобальной переменной?**
Глобальная переменная одна на всех параллельных запросов — id перемешаются.
contextvars копируется по задачам: каждый запрос видит свой id; structlog
`merge_contextvars` подмешивает его в каждую строку лога. → `core/middleware.py`.

**17. Плюсы и минусы `@lru_cache` на `get_settings()`?**
Плюс: конфиг читается один раз, дешёвый доступ. Минус: тесты не могут менять env
после первого вызова — поэтому `create_app(settings)` принимает явный Settings, и
тесты передают свой. → `core/config.py`, `main.py`.

**18. Зачем `SecretStr` для JWT_SECRET?**
Защищает от случайного логирования: `str(secret)` даёт `**********`, реальное
значение только через `get_secret_value()`. → `core/config.py`, `users/deps.py`.

**19. Почему `StrEnum` для ExpiresIn/Visibility?**
Значения — строки enum'а: сериализуются в JSON как есть, сравниваются со строками,
FastAPI рисует их в OpenAPI как допустимые значения. → `pastes/schemas.py`.

**20. Как работает PATCH-семантика через Pydantic?**
`model_fields_set` отличает «поле не прислали» от «прислали null»;
`model_dump(exclude_unset=True)` отдаёт только присланные. Пустой PATCH → 422
(model_validator), явный null для content/visibility/expires_in → 422.
→ `pastes/schemas.py::PasteUpdate`.

**21. Почему лимит контента проверяется в байтах, а не в символах?**
`len(str)` считает символы; «я» — 2 байта UTF-8. 262144 символов «я» = ровно
512 KiB. Валидатор кодирует в UTF-8 и меряет байты; БД дублирует CHECK
`octet_length`. → `pastes/schemas.py`, тест `test_multibyte_content_counted_in_bytes`.

**22. Почему `secrets`, а не `random`, для public_id?**
`random` — предсказуемый PRNG (seed восстанавливается по выходам); unlisted-пасты
должны быть неугадываемыми. `secrets.choice` — криптостойкий источник.
→ `pastes/ids.py`.

**23. Как тест chunked-загрузки использует async-генератор?**
httpx принимает `content=async_generator` и шлёт Transfer-Encoding: chunked без
Content-Length — так проверяется, что middleware буферизует и режет тело по
фактическим байтам. → `tests/api/test_body_limit.py`.

**24. Что даёт mypy strict в этом проекте?**
Ловит опечатки в атрибутах, None-доступ, нетипизированные параметры. Примеры
реальных находок: `Mapped[dict]` без аргументов, `async_sessionmaker` без generic,
возврат Any из structlog. → `pyproject.toml [tool.mypy]`.

**25. Что такое PEP 695 generic `class PaginatedResponse[T]`?**
Новый синтаксис type-параметров (Python 3.12+): T объявляется при классе, без
TypeVar/Generic. Pydantic строит схему для каждого T. → `core/schemas.py`.

**26. Где и почему используется `contextlib.suppress`?**
Там, где исключение ожидаемо и игнорируется осознанно: таймаут ожидания stop-события,
ошибки при остановке продюсера, «пустышечная» Argon2-проверка. Явно показывает
намерение лучше, чем `except: pass`. → `outbox/publisher.py`, `core/security.py`.

**27. Зачем `raise ... from exc` и `from None`?**
`from exc` сохраняет причину (цепочка traceback) — например, EmailTakenError из
IntegrityError. `from None` скрывает внутреннюю причину там, где она не должна
утекать (невалидный JWT → 401 без деталей). → `users/service.py`, `users/deps.py`.

**28. Почему PaginationParams — обычный класс с Query, а не Pydantic-модель?**
FastAPI извлекает query-параметры из сигнатуры `__init__`; класс-зависимость даёт
готовый объект с `.offset` и валидацией ge/le прямо в OpenAPI. → `core/schemas.py`.

**29. Как pytest-asyncio настроен и зачем `asyncio_default_fixture_loop_scope`?**
`asyncio_mode=auto`: async-тесты и фикстуры без декораторов. Явный loop scope
убирает deprecation-warning и фиксирует: каждый тест получает свой loop; сессия
engine создаётся внутри теста, а не глобально. → `pyproject.toml`, `tests/conftest.py`.

**30. Почему coverage показывал 62% сервиса при реально исполненных строках?**
SQLAlchemy async переключает greenlet'ы; трассировщик coverage терял строки после
await. `concurrency = ["greenlet", "thread"]` чинит учёт — стало 98%.
→ `pyproject.toml [tool.coverage.run]`.

---

## 2. FastAPI и HTTP (20)

**1. Опиши жизненный цикл запроса создания пасты.**
RequestID middleware → BodySizeLimit (буферизация ≤1 MiB) → SecurityHeaders →
роутинг → dependency create_rate_limit → get_current_user (JWT + SELECT + commit) →
валидация PasteCreate → сервис: одна транзакция (INSERT paste + outbox) → DTO →
201 + Location → access-log. → `main.py`, `pastes/router.py`, `pastes/service.py`.

**2. В каком порядке исполняются middleware и почему?**
`add_middleware` добавляет наружу: последний добавленный — самый внешний. Порядок:
RequestID (внешний, id есть даже у 413) → SecurityHeaders → BodySizeLimit →
ServerErrorMiddleware → роутер. → `main.py`.

**3. Почему middleware написаны как чистый ASGI, а не BaseHTTPMiddleware?**
BaseHTTPMiddleware оборачивает запрос в задачу с известными проблемами
(streaming, background tasks, contextvars). Чистый ASGI (scope/receive/send)
предсказуем и позволяет буферизовать тело. → `core/middleware.py`.

**4. Как middleware режет chunked-тела без Content-Length?**
Буферизует сообщения `http.request`, считая байты; при превышении — 413; иначе
«переигрывает» тело приложению через `replay_receive`. Память ограничена лимитом.
→ `core/middleware.py::BodySizeLimitMiddleware`.

**5. Как работает кэширование зависимостей в FastAPI?**
Одна и та же зависимость (get_current_user) с одинаковыми параметрами резолвится
один раз за запрос — и в rate-limit dependency, и в эндпоинте. Пользователь
читается из БД единожды. → `pastes/deps.py::create_rate_limit`.

**6. Как сделана опциональная аутентификация GET /pastes/{id}?**
`HTTPBearer(auto_error=False)`: нет заголовка → аноним; заголовок есть, но токен
невалиден → 401 (явное лучше молчаливого). Приватную пасту аноним не увидит.
→ `users/deps.py::get_optional_user`.

**7. Почему эндпоинты возвращают DTO, а не ORM-объекты?**
response_model=PasteRead фильтрует поля (нет owner_id, нет внутренних id), даёт
схему в OpenAPI и отвязывает API от модели БД. ORM может содержать лишнее
(password_hash у User). → `pastes/schemas.py`, `users/router.py`.

**8. Как устроен единый формат ошибок?**
Доменные исключения (AppError-наследники) → обработчик → envelope
`{"error":{code,message,details}}`. RequestValidationError → 422 без `input`/`ctx`
(не эхо-им контент). Непойманное → 500 без traceback в ответе. → `core/errors.py`.

**9. Почему 404, а не 403, для чужой приватной пасты?**
403 подтверждает существование ресурса. Правило «не можешь читать → 404; можешь,
но не владелец → 403» не раскрывает существование приватных паст.
→ `pastes/service.py::_get_writable`, ADR-0008.

**10. Зачем 201 + Location и 204 без тела?**
201 сообщает о создании, Location — канонический URL нового ресурса (клиенту не
нужно парсить тело). 204 — успешное удаление без содержимого; повторный DELETE →
404 (hard delete). → `pastes/router.py`.

**11. Чем PATCH отличается от PUT в нашей реализации?**
PATCH частичный: только присланные поля (exclude_unset). PUT предполагал бы полную
замену ресурса. Мы не реализуем PUT — осознанно. → `pastes/schemas.py::PasteUpdate`.

**12. Идемпотентен ли DELETE? А POST?**
DELETE идемпотентен по состоянию (повтор → 404, ресурса уже нет). POST — нет:
каждый вызов создаёт новую пасту с новым public_id. Это нормальная семантика HTTP.

**13. Зачем ограничение page_size ≤ 100?**
Защита от выгрузки всей таблицы одним запросом (DoS и память). Пагинация
limit/offset с COUNT; keyset — бэклог. → `core/schemas.py`.

**14. Почему все ответы несут `Cache-Control: no-store`?**
Приватные пасты не должны попадать в общие HTTP-кэши; наш Redis-кэш — серверная
деталь. no-store запрещает кэширование клиентом и прокси. → `core/middleware.py`.

**15. Как X-Request-ID помогает отладке?**
Middleware принимает входящий id или генерирует uuid, возвращает в заголовке и
bind'ит в contextvars — все логи запроса (включая ошибки) связаны одним id.
→ `core/middleware.py::RequestIDMiddleware`.

**16. Как ошибки документируются в OpenAPI?**
`responses=COMMON_ERROR_RESPONSES` на роутерах: описания и примеры envelope для
401/403/404/409/413/429/500. 422 FastAPI добавляет сам. → `core/openapi.py`.

**17. Почему невалидное тело — 422, а не 400?**
FastAPI/Pydantic семантически различают: 422 — синтаксически верный JSON с
невалидными полями. Мы сохраняем конвенцию фреймворка и оборачиваем в свой envelope.

**18. Почему 413 возвращается до разбора JSON?**
Middleware стоит снаружи роутера: тело >1 MiB отклоняется до парсинга — экономия
CPU и защита от больших payload'ов. → `core/middleware.py`.

**19. Почему CORS не настроен — это дыра?**
CORS защищает браузерные сценарии cross-origin. Фронтенда нет, API потребляется
серверами/CLI; CORS не механизм аутентификации. При появлении фронтена — добавить
явный allowlist. → `main.py` (отсутствие CORSMiddleware — осознанно).

**20. Зачем lifespan, а не on_event?**
Lifespan — современный контекстный менеджер: создание engine/redis/producer до
приёма запросов и гарантированная очистка после. Тесты запускают его вручную через
`app.router.lifespan_context`. → `main.py`, `tests/conftest.py`.

---

## 3. SQL и PostgreSQL (20)

**1. Почему внутренний PK bigint, а публичный id — отдельная колонка?**
Компактные FK и индексы, локальность вставки; публичный id — случайные 8 символов
base62 (неугадываемость, короткие URL). Разделение ответственностей: адресация vs
идентичность. → ADR-0002, `pastes/models.py`.

**2. Почему коллизии public_id ловятся ограничением, а не pre-SELECT?**
Между SELECT и INSERT другой запрос может вставить тот же id (race). UNIQUE —
единственный арбитр; при IntegrityError сервис регенерирует id (≤5 попыток).
→ `pastes/service.py::create`.

**3. Что такое sqlstate 23505 и почему мы идём по цепочке exc.orig.orig?**
23505 — unique_violation. Диалект asyncpg оборачивает ошибку драйвера в адаптер;
`constraint_name` есть только на внутреннем исключении. Хелпер идёт по цепочке
`.orig`. → `db/errors.py::unique_violation_constraint`.

**4. Какие CHECK-ограничения защищают инварианты?**
content ≤ 524288 байт, language ~ slug-regex, visibility IN (...), view_count ≥ 0.
Приложение даёт красивые 422, БД гарантирует инвариант против любого писателя
(воркер, скрипты, ручной SQL). → `pastes/models.py`, миграция 0001.

**5. Почему VARCHAR+CHECK, а не PostgreSQL ENUM?**
Добавить значение ENUM — `ALTER TYPE`, который нельзя исполнить в транзакции и
который усложняет Alembic. CHECK меняется обычной миграцией. → ADR-0010.

**6. timestamptz vs timestamp: какую ошибку мы поймали?**
timestamptz хранит момент времени (UTC). Модель User без `DateTime(timezone=True)`
заставила asyncpg кодировать aware-datetime как naive → DataError. Тип модели
обязан совпадать с миграцией. → `users/models.py`.

**7. Как реализовано «никогда не истекает» и почему сравнение в SQL?**
`expires_at IS NULL` = never. Фильтр `expires_at > now()` исполняет БД — единые
часы, никакой skew между приложением и БД не воскресит пасту. → `pastes/repository.py`.

**8. Зачем частичные (partial) индексы?**
`ix_pastes_public_created` содержит только public-строки (листинг), `ix_pastes_expires`
— только строки с expires_at (cleanup), `ix_outbox_pending` — только неопубликованные
(outbox poll). Индексы малы и точны. → миграции 0001/0003.

**9. Как устроен индекс листинга владельца?**
`(owner_id, created_at DESC, id DESC)`: фильтр по владельцу + готовый порядок;
id — tiebreaker для одинаковых timestamp, чтобы пагинация была стабильной.
→ миграция 0001.

**10. Почему поиск ILIKE '%q%' без trigram-индекса и как экранируются метасимволы?**
Поиск всегда в рамках owner_id — индекс владельца ограничивает скан. `%`, `_`, `\`
экранируются, иначе пользовательский `%` стал бы wildcard. pg_trgm — бэклог.
→ `pastes/repository.py::list_by_owner`.

**11. Что делают FOR UPDATE и SKIP LOCKED?**
FOR UPDATE блокирует строку до конца транзакции: конкурентный PATCH/DELETE ждёт и
видит актуальное состояние (или отсутствие строки → 404). SKIP LOCKED пропускает
занятые строки — несколько издателей outbox не конфликтуют. → `pastes/repository.py`,
`outbox/repository.py`.

**12. Какой уровень изоляции используется и что он гарантирует?**
READ COMMITTED (дефолт PG): каждый statement видит закоммиченное на момент начала
statement. Для наших операций достаточно: атомарность paste+outbox и FOR UPDATE
закрывают гонки. Serializable не нужен.

**13. Сколько запросов делает пагинированный листинг?**
Два: COUNT(*) с теми же фильтрами и SELECT страницы. На наших объёмах дёшево;
альтернатива — keyset без total (бэклог). → `pastes/repository.py`.

**14. Почему у outbox_events нет FK на pastes?**
Событие paste.deleted должно пережить удаление пасты. FK с CASCADE удалил бы
событие вместе с пастой — потеря факта. → ADR-0006, `outbox/models.py`.

**15. Почему payload — JSONB?**
Структурированные данные с возможностью индексации/запросов в будущем; TEXT не
дал бы валидацию JSON на стороне БД. → `outbox/models.py`.

**16. Identity vs SERIAL?**
`GENERATED ... AS IDENTITY` — стандарт SQL, явное управление (always/by default);
SERIAL — наследие PG. В миграциях Identity(always=False), в моделях autoincrement.

**17. Как устроена надёжность миграций?**
Alembic async-env; миграции пишутся вручную (autogenerate — черновик); upgrade —
явный шаг деплоя, не на старте приложения (race реплик). CI гоняет up→down→up на
чистой БД. → `alembic/env.py`, `.github/workflows/ci.yml`.

**18. Почему миграция 0002 удаляет анонимные пасты?**
owner_id становится NOT NULL; у анонимных паст нет владельца, который мог бы их
«забрать». Удаление — осознанное разрушающее действие, задокументировано в
docstring миграции и в docs. → `alembic/versions/0002_paste_ownership.py`.

**19. Где в проекте мог бы возникнуть N+1 и почему его нет?**
N+1 возник бы при ленивых relationship (paste.owner.email на каждый item). У нас
нет relationship вообще: листинги мапят ORM→DTO без дополнительных запросов.
→ `pastes/models.py`, `pastes/service.py`.

**20. Как работает дедупликация и upsert аналитики одним SQL?**
`INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING event_id`: пустой RETURNING
= дубль. Для analytics_daily: `ON CONFLICT (day) DO UPDATE SET count = count +
EXCLUDED.count` — атомарное накопление. → `analytics/processor.py`.

---

## 4. Redis (15)

**1. Опиши cache-aside в нашем коде.**
GET: пробуем `paste:{id}`; hit — лёгкий авторитетный SELECT (visibility, owner_id,
фильтр непросроченности по часам БД) и отдаём кэшированный DTO, только если доступ
актуален; miss — полный SELECT, проверка доступа, SET с TTL. Запись: после коммита
DEL ключа. Кэш экономит передачу контента, а не проверку доступа.
→ `pastes/cache.py`, `pastes/service.py`, `pastes/repository.py::get_access_info`.

**2. Почему при инвалидации DEL, а не перезапись кэша?**
Перезпись конкурентными запросами может положить устаревшее значение (порядок
записей не гарантирован). DEL возвращает источник правды к БД; следующий читатель
наполнит кэш актуальным. Остаточная гонка ограничена TTL. → ADR-0005.

**3. Из чего складывается TTL и зачем каждая часть?**
`min(300 + jitter(0..30), остаток_до_expires_at)`: база ограничивает staleness;
jitter разводит одновременное истечение горячих ключей; обрезка по expires_at
применяется **после** jitter, поэтому кэш никогда не переживает пасту.
→ `pastes/cache.py::cache_ttl_seconds`.

**4. Почему приватные пасты не кэшируются?**
Ключ `paste:{id}` общий для всех читателей; приватный контент под ним стал бы
каналом утечки (и потребовал бы viewer-scoped ключей). Owner-only чтения редки —
кэш не нужен. → `pastes/service.py::get`.

**5. Зачем перепроверять доступ при отдаче из кэша?**
Инвалидация (post-commit DEL) может не пройти (Redis моргнул) или сработать
stale-repopulation гонка. Если доверять кэшу, anonymous получил бы контент пасты,
ставшей private или удалённой. Поэтому каждый hit ре-авторизуется против БД
(visibility + непросроченность по часам БД): устаревшая запись не может обойти
актуальные права. Цена — один лёгкий индексный SELECT на hit; корректность
конфиденциальности важнее максимальной скорости hit. → `pastes/service.py::get`,
ADR-0005.

**6. Что значит fail-open и где он применён?**
Отказ Redis не ломает запрос: кэш-операции логируют warning и возвращают None,
rate limiter пропускает. Доступность важнее строгости на нашем масштабе; риск
(brute-force во время outage) задокументирован. → `pastes/cache.py`, `core/ratelimit.py`.

**7. Как устроен ключ фиксированного окна?**
`rl:{scope}:{identity}:{floor(now/window)}` — каждый window свой ключ с TTL=window.
Минус: всплеск до 2× лимита на границе окон — принят осознанно. → `core/ratelimit.py`.

**8. Почему INCR и EXPIRE объединены в Lua?**
Две команды не атомарны: падение между ними оставит ключ-счётчик без TTL навсегда
(вечный бан). Lua исполняется атомарно: EXPIRE ставится только при count==1.
→ `core/ratelimit.py::_FIXED_WINDOW_LUA`.

**9. Что даёт register_script?**
redis-py загружает скрипт (SCRIPT LOAD) и вызывает по SHA (EVALSHA) — экономия
трафика; при NOSCRIPT сам перезагружает. → `core/ratelimit.py`.

**10. Как считается Retry-After?**
Остаток текущего окна: `window - now % window` (минимум 1 с). Клиент знает, когда
окно сменится. → `core/ratelimit.py`.

**11. Зачем decode_responses=True?**
Получаем str вместо bytes — JSON кэша и счётчики удобнее обрабатывать без
ручного decode. → `main.py`.

**12. Почему /health возвращает 200 при мёртвом Redis?**
Redis — деградация, не отказ: CRUD работает через БД. `degraded: true` сигнализирует
оператору; 503 только при мёртвой БД (источник правды). → `health.py`.

**13. Что такое cache stampede и почему у нас нет lock'а?**
Массовый промах по горячему ключу → лавина запросов в БД. При ≤100 RPS это несколько
параллельных SELECT, не авария; single-flight lock — бэклог (ADR-0005).

**14. Почему view_count в ответе может отставать?**
Кэшированный DTO содержит счётчик на момент наполнения; воркер обновляет БД, но
кэш живёт до TTL/инвалидации. Eventually consistent — задокументированный
компромисс, не баг. → ADR-0005, README limitations.

**15. Как тесты изолированы от dev-кэша?**
Отдельный Redis DB index 1 (`TEST_REDIS_URL`), `flushdb` перед каждым тестом;
TRUNCATE всех таблиц в БД. → `tests/conftest.py`.

---

## 5. Kafka и событийная архитектура (20)

**1. Чем синхронная обработка отличается от асинхронной событийной?**
Синхронная: клиент ждёт всю работу (аналитика тормозила бы каждый GET). Событийная:
API кладёт событие и отвечает; воркер обрабатывает позже пачками. Отказ воркера не
влияет на CRUD. → `docs/kafka-explained.md`.

**2. Что такое dual-write problem и как её решает outbox?**
«COMMIT в PG, потом send в Kafka» — падение между шагами теряет событие (или
создаёт фантом при обратном порядке). Outbox: событие пишется в той же транзакции,
что и данные; отдельный издатель гарантирует доставку. → `outbox/`, ADR-0006.

**3. Разница at-least-once / at-most-once / exactly-once effect?**
At-least-once: не теряем, возможны дубли (CRUD-события). At-most-once: возможны
потери, дублей нет (просмотры). Exactly-once effect: дедупликация делает повтор
безвредным — доставка всё равно at-least-once. → ADR-0006/0007.

**4. Почему viewed-события не через outbox?**
Запись в БД на каждый GET убила бы смысл кэша и добавила латентность. Просмотры —
массовые и малоценные: потеря пары допустима. Разная ценность → разные гарантии.
→ `pastes/events.py`.

**5. Зачем schema_version в конверте и почему payload без контента?**
Версия позволяет эволюционировать формат без поломки консьюмеров. Контент не
нужен аналитике, а его хранение в событиях — размер и приватность.
→ `events/schemas.py`.

**6. Почему три топика, а не один?**
CRUD-события (надёжные, retention 7d) и просмотры (массовые, 3d) имеют разный
объём и семантику ретраев; DLQ (14d) изолирует битые. Разделение упрощает
консьюмер и retention. → `events/topics.py`.

**7. Что даёт ключ сообщения public_id?**
Одинаковый ключ → одна партиция → порядок событий одной пасты сохраняется.
Для счётчиков порядок не критичен (сложение коммутативно), но гарантия полезна для
будущих консьюмеров. → ADR-0007.

**8. Что дают acks=all и enable_idempotence продюсеру?**
acks=all: брокер ждёт репликации (у нас RF=1 — записи на диск лидера).
Idempotence: broker-side дедупликация ретраев продюсера (PID+sequence) — ретрай не
создаёт дубль в топике. Дубли на уровне приложения всё равно возможны → дедупликация
консьюмера обязательна. → `events/producer.py`.

**9. Что произойдёт, если издатель упадёт между ack и marking?**
Строки остались pending (published_at IS NULL) → после рестарта публикуются снова
→ at-least-once. Консьюмер дедуплицирует по event_id. Ничего не теряется.
→ `outbox/publisher.py::publish_pending_batch`.

**10. Почему offset коммитится после коммита БД?**
Наоборот — потеря события: offset закоммичен, эффект ещё нет, падение → событие
пропущено. После — повторная доставка, которую дедупликация делает безвредной.
→ `analytics/consumer.py::consume_batch`.

**11. Как работает дедупликация консьюмера?**
`INSERT INTO processed_events ... ON CONFLICT DO NOTHING RETURNING event_id` в той
же транзакции, что и эффект. Пустой RETURNING → дубль → пропускаем. Retention 14d >
retention топиков 7d: повтор не обгонит дедуп-состояние. → `analytics/processor.py`.

**12. Что делает консьюмер при недоступной БД?**
Не коммитит offsets, `seek` на начало пачки, backoff 1→30 с, повторный poll.
События не теряются и не «проскакивают». Тот же путь при отказе отправки в DLQ
(`KafkaUnavailableError`/`TimeoutError` входят в `RECOVERABLE_BATCH_ERRORS`).
→ `analytics/consumer.py`.

**13. Зачем DLQ и почему битое сообщение не блокирует партицию?**
«Ядовитые» записи (битый JSON, неподдерживаемый event_type/schema_version,
невалидный payload) сразу уходят в `paste-events-dlq` и пропускаются — иначе
консьюмер вечно спотыкался бы об них (poison pill). Повторов нет: это
детерминированные сбои, повтор тех же байтов не поможет. В `processed_events`
такие записи не попадают. DLQ разбирается вручную. → `analytics/processor.py`.

**14. Почему auto_offset_reset=earliest?**
Новая группа должна прочитать накопленные события (например, после простоя), а не
пропустить их. Для аналитики полнота важнее «свежести». → `worker.py`.

**15. Что такое KRaft и чем ограничен RF=1?**
KRaft — метаданные Kafka в самом Kafka (без ZooKeeper). RF=1: потеря брокера =
потеря необработанных событий топиков; CRUD восстановим из outbox, просмотры — нет.
Продакшен: RF=3. → `docker-compose.yml`, ADR-0007.

**16. Как API остаётся работоспособным без Kafka?**
Продюсер стартует лениво с таймаутом и cooldown; viewed — best-effort (drop+log);
CRUD-события копятся в outbox. Compose: api не зависит от kafka. → `events/producer.py`,
`docker-compose.yml`.

**17. Как быстро сходится view_count?**
Издатель ~0.5 с + пачка консьюмера ~1 с: секунды. Проверено живьём: 4 GET →
view_count=4 в БД. Кэшированные ответы могут отставать до TTL. → `docs/data-flow.md`.

**18. Почему outbox чистится через 7 дней, а processed_events через 14?**
Опубликованные события больше не нужны (Kafka хранит 7d). Дедуп-состояние должно
переживать максимальную возможную повторную доставку (retention топика + запас).
→ `analytics/maintenance.py`.

**19. Как масштабировать воркер горизонтально?**
Издатель: SKIP LOCKED — конкурентные издатели берут разные строки. Консьюмер:
group coordinator раздаёт партиции. Maintenance: идемпотентные DELETE. Три процесса
без координации. → ADR-0009.

**20. Что будет, если Kafka лежит час?**
CRUD работает; outbox копится в PG (тысячи строк — не проблема); просмотры теряются
(at-most-once). После восстановления издатель вычитывает backlog, аналитика
догоняет. Ничего не ломается. → ADR-0006.

---

## 6. Docker, тестирование и CI/CD (15)

**1. Как устроен Dockerfile и зачем multi-stage?**
Стадия builder: uv sync --frozen --no-dev (кэш зависимостей отдельно от кода).
Финальная: python:3.12-slim + готовый .venv, non-root appuser (uid 10001). Меньше
поверхность атаки и размер. → `docker/Dockerfile`.

**2. Почему один образ для api и worker?**
Один код, разные команды (`uvicorn ...` vs `python -m pastebin.worker`). Меньше
сборки/хранения; масштабирование — отдельный сервис compose. → ADR-0009.

**3. Какие healthchecks настроены и зачем heartbeat-файл?**
pg: pg_isready; redis: PING; kafka: kafka-topics.sh --list; api: urllib GET /health;
worker: mtime /tmp/worker-heartbeat < 120 с (воркер без HTTP-порта — файловый
индикатор живости maintenance-цикла). → `docker-compose.yml`, `analytics/maintenance.py`.

**4. Зачем restart: unless-stopped (находка аудита)?**
Worker fail-fast: упавший цикл завершает процесс. Без restart policy контейнер
остался бы мёртвым — события копились бы, но не обрабатывались. unless-stopped
поднимает его автоматически. → `docker-compose.yml`.

**5. Почему api зависит только от postgres/redis, но не от kafka?**
Kafka не нужна для CRUD (outbox буферизует, viewed best-effort). Зависимость от
kafka блокировала бы старт API при проблемах брокера — нарушение требования
«Kafka не обязательна». → `docker-compose.yml`.

**6. Зачем Kafka два listener'а (kafka:9092 и localhost:29092)?**
Контейнеры ходят по advertised `kafka:9092` (dns compose), хостовые тесты — по
`localhost:29092`. Один advertised listener на оба мира невозможен: клиент
получает адрес брокера из метаданных и должен его резолвить. → `docker-compose.yml`.

**7. Как управляются секреты в конфигурации?**
.env (git-ignored) → compose подставляет JWT_SECRET; приложение падает на старте
при секрете < 32 символов. .env.example документирует переменные без реальных
секретов. → `core/config.py`, `main.py`, `.env.example`.

**8. Как устроена тестовая пирамида проекта?**
Unit (чистые функции: expiration, access, TTL, схемы) → API-интеграция (реальный
ASGI + PG + Redis, Kafka-фейк) → worker-тесты (batch-функции с фейками) → 2
интеграционных с реальным брокером. 111 тестов, покрытие ~90%. → `tests/`.

**9. Почему тесты накатывают реальные миграции?**
Схема — источник правды для тестов: autogenerate-дрейф или ошибка миграции ловятся
сразу. Session-фикстура создаёт pastebin_test и зовёт `alembic upgrade head`
subprocess'ом; между тестами TRUNCATE всех таблиц. → `tests/conftest.py`.

**10. Что такое DI-шов для Kafka в тестах?**
`app.state.event_producer` подменяется CapturingProducer'ом: API-тесты не требуют
брокера и могут ассертить сами события (topic, envelope, request_id). →
`tests/helpers.py`, `tests/api/test_outbox.py`.

**11. Как доказано, что второй GET обслуживается кэшем?**
Счётчик SELECT'ов через событие SQLAlchemy `before_cursor_execute`: после
прогрева кэша обнуляем, делаем GET, ассертим 0 запросов. → `tests/conftest.py`,
`tests/api/test_cache.py`.

**12. Зачем `raise_app_exceptions=False` в ASGITransport?**
По умолчанию httpx пробрасывает исключения приложения в тест — нельзя проверить
ответ 500-обработчика. С False получаем настоящий 500-envelope (тест атомарности
outbox). → `tests/conftest.py`.

**13. Что делает CI и почему миграции гоняются up/down/up?**
Три job'а: quality (ruff+mypy), tests (сервисы PG/Redis/Kafka, миграции с нуля
up→down→up, pytest с coverage-гейтом 85%), docker (сборка образа + compose config).
Down-up проверяет обратимость миграций — надёжность деплоя. → `.github/workflows/ci.yml`.

**14. Как интеграционные тесты сосуществуют с отсутствующим брокером?**
Маркер `kafka` + autouse-фикстура: socket-connect к localhost:29092, при неудаче
`pytest.skip`. Локальный быстрый цикл не требует Kafka; CI и полный стек — гоняют.
→ `tests/worker/test_kafka_integration.py`.

**15. Что обеспечивает воспроизводимость сборки?**
uv.lock (точные версии), `--frozen` в CI/Docker, pinned-образы PG/Redis/Kafka,
.dockerignore (тесты/доки не попадают в образ), .env.example. Чистая машина:
clone → cp .env → compose up → миграции → работает. → README Quickstart.

---

## Как пользоваться этим документом

1. Пройди блок за блоком, отвечай вслух до чтения ответа.
2. Открывай указанный модуль и проверяй ответ по коду — собеседование любит
   «а покажите, где это у вас».
3. Слабые блоки повтори через день; сильные — через неделю.
4. Дополнительные вопросы по итерациям — в `docs/learning-notes.md`.
