# @hoshinotatsuya/bullmq-kit

[![npm](https://img.shields.io/npm/v/@hoshinotatsuya/bullmq-kit.svg)](https://www.npmjs.com/package/@hoshinotatsuya/bullmq-kit)
[![CI](https://github.com/HoshinoTatsuya/bullmq-kit/actions/workflows/ci.yml/badge.svg)](https://github.com/HoshinoTatsuya/bullmq-kit/actions/workflows/ci.yml)

[English](./README.md) · [Changelog](./CHANGELOG.md)

Набор для эксплуатации BullMQ с открытым кодом в продакшене: потолки на группу, общие для всех реплик (одновременность, темп, справедливая доля пула), парковка задач у потолка с паузой, ограничением длины и приоритетами внутри группы, мягкая остановка Worker, очередь мёртвых, уборка осиротевших задач и инспектор очередей. Это не клон BullMQ Pro: пакет оборачивает обработчик Worker и Redis и не меняет того, как BullMQ выбирает задачи.

Почему потолок — множество держателей: потолок задач на арендатора для BullMQ на счётчике Redis `INCR`/`DECR` молча расползается: когда снятие одной упавшей попытки приходит трижды (из её `finally`, из обработчика `failed` у Worker и из защиты, которая освобождает слот перед повтором), потолок 3 пропускает 5 задач; здесь группа — множество держателей со сроками, поэтому повторное снятие ничего не освобождает, а слот упавшего воркера возвращается сам.

## Установка

```sh
npm install @hoshinotatsuya/bullmq-kit ioredis
# for the /bullmq entry point (acquireOrDelay, acquireOrPark, WorkerShutdown, dead-letter queue):
npm install bullmq
```

## Пример

```ts
import { GroupConcurrency } from '@hoshinotatsuya/bullmq-kit';
import { acquireOrDelay } from '@hoshinotatsuya/bullmq-kit/bullmq';
import { Worker } from 'bullmq';
import { Redis } from 'ioredis';

const slots = new GroupConcurrency(new Redis({ commandTimeout: 5_000 }), { prefix: 'myapp:tenant-slots' });
const slot = { limit: 3, ttlMs: 60_000 }; // a crashed holder frees its slot after ttlMs

export const worker = new Worker<{ tenantId: string }>(
  'reports',
  async (job, token) => {
    const holder = `${job.queueName}:${job.id}`;
    // At the limit the job moves to `delayed` with backoff: not failed, no attempt spent.
    await acquireOrDelay(job, token, () => slots.acquireDetailed(job.data.tenantId, holder, slot));
    try {
      // ... the work; for work longer than ttlMs call slots.heartbeat(...) or use slots.withSlot
    } finally {
      await slots.release(job.data.tenantId, holder); // idempotent: a repeated release frees nothing
    }
  },
  { connection: new Redis({ maxRetriesPerRequest: null }) },
);
```

Потолки работают и без BullMQ: `GroupConcurrency` нужен только клиент Redis с `eval`; если у клиента есть и `evalsha` (он есть у любого клиента ioredis), скрипты уходят по SHA (`EVALSHA`) ([Быстрый старт](#быстрый-старт)).

## Почему не X?

| Подход | Потолок на группу, общий для всех реплик | Что учесть |
|---|---|---|
| Самописный счётчик `INCR`/`DECR` на группу | да, один строковый ключ | верен, только если каждое снятие доставлено ровно один раз. [`repro/counter-vs-holders.ts`](./repro/counter-vs-holders.ts) доставляет снятие одной задачи трижды на настоящем Redis и печатает 5 работающих задач у счётчика и 3 у `GroupConcurrency`; [`group-concurrency.redis.spec.ts`](./src/group-concurrency/group-concurrency.redis.spec.ts) (тест «release is idempotent») держит тот же случай для этого пакета. Упавший воркер свой `DECR` не пришлёт никогда. Счётчик, который заодно записывает держателя (`SET holder NX` и `INCR` в одном скрипте, `DECR` только если `DEL` удалил держателя), повторные снятия игнорирует, но слот упавшего держателя вернуть всё равно не может, не зная, кто его держал, — а это снова множество держателей. Зато проще: одна команда на вызов, без скриптов |
| [Глобальная параллельность](https://docs.bullmq.io/guide/queues/global-concurrency) и [ограничитель темпа](https://docs.bullmq.io/guide/rate-limiting) BullMQ | нет: одно значение на всю очередь | встроено в открытую BullMQ, ничего дополнительно запускать не нужно; задача, упёршаяся в темп, остаётся в `wait`. Ключи групп в ограничителе темпа убраны в BullMQ 3.0 (та же страница) |
| [Группы BullMQ Pro](https://docs.bullmq.io/bullmq-pro/groups) | да: [`group.concurrency`](https://docs.bullmq.io/bullmq-pro/groups/concurrency), общий для всех воркеров; [темп на группу](https://docs.bullmq.io/bullmq-pro/groups/rate-limiting) | [коммерческая](https://docs.bullmq.io/bullmq-pro/introduction) версия от авторов BullMQ, и работает она внутри очереди: воркеры берут задачи из групп по очереди (по кругу), так что всплеск одного арендатора не задерживает другого; ещё в Pro есть [пакеты](https://docs.bullmq.io/bullmq-pro/batches) (воркер берёт несколько задач за один запуск) и [observables](https://docs.bullmq.io/bullmq-pro/observables) (повторённая задача продолжает с последнего выданного значения). Ничего из этого здесь нет, и так задумано: это набор для эксплуатации вокруг обработчика Worker, а не клон Pro. [Пауза группы](https://docs.bullmq.io/bullmq-pro/groups/pausing-groups), [предельный размер группы](https://docs.bullmq.io/bullmq-pro/groups/max-group-size) и [приоритеты внутри группы](https://docs.bullmq.io/bullmq-pro/groups/prioritized) появились здесь в 0.13.0, но как обёртка вокруг выборки: задача всё равно выбирается один раз, прежде чем встать в очередь, `pause` останавливает слоты группы (а не выборку), ограничение (`maxLineLength`) задаёт длину очереди запаркованных задач группы (задача сверх него ждёт с растущей задержкой `acquireOrDelay` или проваливается, а Pro отказывает в добавлении), а приоритет упорядочивает эту очередь. С `acquireOrDelay` задача у потолка уходит в `delayed` с растущей задержкой (порядка внутри группы нет); с `acquireOrPark` она встаёт в очередь своей группы, пока освобождение не передаст ей слот (каждая постановка — ещё один старт, `attemptsStarted`; всплеск одного арендатора выбирается целиком раньше, чем дойдёт до задач другого). Взамен один захват может охватить несколько групп (`acquireMany`), а пул можно делить по весам (`FairShare`). На Pro этот пакет не проверялся, а его уборку сирот к очередям Pro подключать нельзя |
| [bottleneck](https://github.com/SGrondin/bottleneck) `Group` с хранилищем Redis | да: `maxConcurrent` на ключ общий через Redis | по его README ждущие задачи остаются локальными в каждом процессе, и приоритеты тоже действуют только внутри одного лимитера; задачи упавшего клиента снимаются только по `expiration`, а задача, работающая дольше `expiration`, проваливается. Время его скрипты берут у сервера Redis (`redis.call('time')`), повторный вызов колбэка задачи игнорируется, а лимитеры `Group` истекают после 5 минут простоя (`timeout`, по умолчанию 300 000 мс). Он сильнее в управлении темпом (`minTime`, `reservoir`) и не привязан к BullMQ. Последний выпуск в npm — 2.19.5 (2019-08-03) |
| [redis-semaphore](https://github.com/swarthy/redis-semaphore) `Semaphore` | да: семафор на сортированном множестве Redis, общий через Redis | библиотека общего назначения для Node.js (6.0.0, 2026-10-12), не привязана к BullMQ: в ней есть ещё мьютекс, семафор с несколькими разрешениями и варианты Redlock поверх нескольких независимых узлов Redis, а занятые блокировки она продлевает сама. Снятие у неё — `ZREM` по идентификатору, так что повторное снятие ничего не меняет; скрипты идут через `EVALSHA`; свой `identifier` вместе с `acquiredExternally` позволяет другому процессу (обработчику задачи) продлевать и снимать блокировку. Сроки считаются по часам клиента (скрипт захвата получает `now` от вызывающего), поэтому её README просит держать `lockTimeout` больше расхождения часов между узлами; ждущий `acquire` повторяет попытку каждые `retryInterval` (по умолчанию 10 мс). Здесь держатель — задача BullMQ без дополнительной обвязки, задачу у потолка можно перенести в `delayed` (`acquireOrDelay`), ожидающего будит `release` (с резервной перепроверкой раз в секунду), а один захват может охватить несколько групп (`acquireMany`) |
| [`@sparq/bullmq-groups`](https://github.com/sparq-ai/bullmq-groups) 0.1.5 | да: `group.concurrency`, как в Pro | группы для открытого BullMQ с API по образцу Pro: задача ждёт в списке своей группы в Redis и попадает в BullMQ, только когда в группе есть свободный слот; очерёдность по кругу между группами, FIFO внутри группы. Если такая очерёдность нужна без Pro, начните с него. По README (прочитан 2026-12-22, здесь не запускался): новый, «not yet run in production»; нет лимитов частоты для групп; примерно в 2,5 раза больше работы Redis на задачу, чем у обычного BullMQ; ставить задачи нужно через его `GroupQueue` |

Ячейки про BullMQ и BullMQ Pro взяты из их документации на 2026-11-29 (страницы групп, пакетов и observables Pro перечитаны 2026-12-13); про bottleneck — из его README и исходников (2.19.5), про redis-semaphore — из её README и исходников (6.0.0), оба прочитаны 2026-12-07; строка про счётчик — из воспроизведения и теста, на которые она ссылается.

## Воспроизвести самому

[`repro/`](./repro/README.md) запускает дефект счётчика на настоящем Redis одной командой, `sh repro/run.sh` (нужен только docker): самую короткую форму и полный сценарий на BullMQ 6 с проваленными попытками, повторами и воркером, убитым посреди задачи. В нём самописный лимит 3 на `INCR`/`DECR`, который снимает слот в `finally` и в обработчике `stalled`, пропускал до 6 задач одновременно, когда воркер умирал в первой волне выборки (при более поздней смерти — от 3 до 5, в большинстве раундов не больше 3: момент задаётся `REPRO_VICTIM`), с ещё двумя местами снятия — от 5 до 12 при любом моменте, а `GroupConcurrency` — 3. Третья сторона паркует вместо отсрочек (`acquireOrPark`): тоже 3 в каждом раунде, при 2,5 выборки на задачу вместо 5,6–6,0. CI гоняет его на каждый push в main и на каждый pull request.

## Что делает пакет

- **`GroupConcurrency`** — не больше N одновременных задач на группу (арендатор, проект, IP), общий для всех реплик потолок, с продлением аренды, ожиданием вместо опроса, захватом нескольких групп по принципу «всё или ничего» и паузой группы (ни одного нового слота ни по одному пути; идущие задачи доработают). [GroupConcurrency](#groupconcurrency)
- **`GroupRateLimit`** — ведро токенов на группу (N стартов за интервал). [GroupRateLimit](#groupratelimit)
- **`FairShare`** — один пул, поделённый между группами справедливо, по весам. [FairShare](#fairshare)
- **`acquireOrDelay`** — у потолка перенести задачу BullMQ в `delayed` с экспоненциальной задержкой, а не провалить её и не тратить попытку. [acquireOrDelay](#acquireordelay-bullmq)
- **`acquireOrPark`** — у потолка (или в группе на паузе) поставить задачу BullMQ в очередь её группы — по приоритету задачи, FIFO внутри приоритета, с необязательным ограничением длины; освобождение передаёт слот первой в очереди. [Парковка](#парковка-acquireorpark-bullmq)
- **`WorkerShutdown`** — дренировать Worker в пределах grace-периода оркестратора, прервать то, что не успело, и сообщить, что прервано. [WorkerShutdown](#workershutdown-и-shutdowndeadlineerror-bullmq)
- **`attachDeadLetter` / `retryDeadLetter`** — копировать окончательно провалившиеся задачи в очередь мёртвых и запускать их заново. [Очередь мёртвых](#очередь-мёртвых-bullmq)
- **`OrphanedJobsCleanup`** — удалять хэши задач, на которые не ссылается ни один индекс статуса, с проверкой версии BullMQ и атомарной проверкой-с-удалением. [OrphanedJobsCleanup](#orphanedjobscleanup-orphan-cleanup)
- **`QueueInspector` / `toPrometheus`** — здоровье очереди (зависшие активные задачи, самая старая ждущая, опоздавшие отложенные, рост failed) в текстовом формате Prometheus. [QueueInspector](#queueinspector-и-toprometheus-inspect)

## Содержание

- [Требования](#требования)
- [Быстрый старт](#быстрый-старт)
- [Входы пакета](#входы-пакета)
- [Использование и API](#использование-и-api)
- [Производительность](#производительность)
- [Гарантии и ограничения](#гарантии-и-ограничения)
- [Поведение при отказах](#поведение-при-отказах)
- [Совместимость](#совместимость)
- [Проверка и разработка](#проверка-и-разработка)

## Требования

| peer-зависимость | Диапазон | Кому нужна |
|---|---|---|
| `ioredis` | `^5 \|\| ^6` | всем входам (потолкам годится любой клиент с `eval`) |
| `bullmq` | `^5 \|\| ^6`, необязательная | только `@hoshinotatsuya/bullmq-kit/bullmq` |

Node.js ≥ 24. Пакет — CommonJS с декларациями типов, грузится и из ESM.

**Только Redis и Valkey — для собственного состояния пакета.** `GroupConcurrency`, `GroupRateLimit`, `FairShare`, `/inspect` и `/orphan-cleanup` держат или читают свои данные в Redis (или Valkey), на каком бы хранилище ни жили очереди. BullMQ 6 умеет держать очередь в PostgreSQL (`createPostgresBackend`): помощники `/bullmq` (`acquireOrDelay`, `acquireOrPark` с `bullmqWaker`, `WorkerShutdown`, `attachDeadLetter`, `retryDeadLetter`) ходят только через API Job и Queue и проходят на такой очереди (BullMQ 6.0.0 и 6.7.7, PostgreSQL 17, `pnpm run test:postgres`), а потолки лежат в Redis рядом. `/inspect` и `/orphan-cleanup` читают ключи очереди в Redis и очередь в PostgreSQL не видят: инспектор отвечает для неё `known: false` (в метриках нет счётчиков задач), а уборка называет её в `unsupportedQueues` (нет версии в `meta` в Redis).

## Быстрый старт

```ts
import { GroupConcurrency, isAdmitted } from '@hoshinotatsuya/bullmq-kit';
import { Redis } from 'ioredis';

const redis = new Redis(process.env.REDIS_URL ?? 'redis://127.0.0.1:6379');
const slots = new GroupConcurrency(redis, { prefix: 'myapp:tenant-slots' });

export async function handle(tenantId: string, jobId: string): Promise<string> {
  // ttlMs is how long a slot survives a crashed holder, not how long the work takes:
  // withSlot renews the slot every ttlMs / 3 while the work runs.
  const result = await slots.withSlot(
    tenantId,
    `reports:${jobId}`,
    { limit: 3, ttlMs: 30_000 },
    async (signal) => {
      // Long work must listen to `signal`: it is aborted with SlotLostError when the slot is lost.
      signal.throwIfAborted();
      return `report for ${tenantId}`;
    },
  );
  if (!isAdmitted(result)) {
    // The tenant already runs 3 jobs. retryAfterMs is the worst case (all holders crash), not a schedule.
    throw new Error(`busy, worst-case retry in ${result.retryAfterMs ?? 'never'} ms`);
  }
  return result.value;
}
```

Весь код этого README — выдержки из [`examples/`](./examples): примеры проверяются `pnpm run typecheck` против исходников пакета, а тест (`src/readme-examples.spec.ts`) краснеет, если блок README разошёлся с примерами.

## Входы пакета

| Вход | Что экспортирует | Нужно установить |
|---|---|---|
| `@hoshinotatsuya/bullmq-kit` | `GroupConcurrency`, `LineSweeper`, `GroupRateLimit`, `FairShare`, `ACQUIRE_OUTCOME`, `isAdmitted`, `WAKE_OUTCOME`, `LINE_DEFAULTS`, `SlotLostError`, `SlotLostDuringWorkError`, типы | `ioredis` |
| `@hoshinotatsuya/bullmq-kit/bullmq` | `acquireOrDelay`, `delayResolver`, `DELAY_ON_LIMIT_DEFAULTS`, `acquireOrPark`, `bullmqWaker`, `WorkerShutdown`, `ShutdownDeadlineError`, `attachDeadLetter`, `retryDeadLetter`, `DEAD_LETTER`, типы | `ioredis`, `bullmq` |
| `@hoshinotatsuya/bullmq-kit/orphan-cleanup` | `OrphanedJobsCleanup`, `BULLMQ_KEYS`, `BULLMQ_SUPPORTED_VERSIONS`, `CLEANUP_DEFAULTS`, `CLEANUP_STOP_REASON`, `ORPHAN_VERDICT`, `unsupportedBullmqVersion`, типы | `ioredis` (сам `bullmq` не загружается) |
| `@hoshinotatsuya/bullmq-kit/inspect` | `QueueInspector`, `toPrometheus`, `lineToPrometheus`, `INSPECT_STATUSES`, типы `QueueHealth`, `QueueInspection` | `ioredis` (сам `bullmq` не загружается) |

`acquireOrDelay` намеренно **не** экспортируется из корня: `bullmq` — необязательный peer, и корневой вход обязан грузиться в проекте без него (тест грузит корень с запрещённым `bullmq`, а загрузка `/bullmq` при этом падает). Ленивый `require('bullmq')` за реэкспортом из корня перенёс бы отказ «bullmq не установлен» со старта процесса на первый захват, упёршийся в потолок, то есть в рабочую нагрузку. Для `moduleResolution: node` подпути описаны и в `typesVersions`. Все экспортируемые константы глубоко заморожены.

## Использование и API

### `GroupConcurrency`

`new GroupConcurrency(redis, options)`

| Настройка | По умолчанию | Смысл |
|---|---|---|
| `prefix` | — (обязательна) | префикс ключей, ключи — `<prefix>:<group>`. Берите свой префикс для каждой системы, даже на разных инстансах Redis. В Redis Cluster префиксу нужен хэш-тег (`{myapp}:slots`): `acquireMany`, ожидание и очередь парковки объявляют в одном скрипте ключи нескольких групп или общие ключи префикса, а конструктор отказывает префиксу без тега для всех методов, так что все группы префикса живут на одном шарде (см. [ограничения](#гарантии-и-ограничения)) |
| `onOutcome(group, outcome)` | — | хук метрик, вызывается после ответа Redis на каждый захват (у `acquireMany` — по каждой группе с её исходом при успехе и по каждой упёршейся при отказе). Исключения и отклонённые промисы хука глотаются (иначе слот, уже занятый в Redis, утёк бы к вызывающему, получившему исключение). `group` — внешний ввод: метку Prometheus из него делайте, только если число групп ограничено |
| `cluster` | определяется по клиенту (`isCluster`) | режим Redis Cluster: префикс без хэш-тега `{…}` отвергается в конструкторе, а не всплывает позже как `CROSSSLOT` |
| `subscriber` | — | отдельное соединение (`redis.duplicate()`) для `acquireWaiting` и `withSlot(…, wait)`. Без него ожидание — отказ; остальное работает |
| `line` | — | парковка: `{ wake, promoteRetryMs = 5 000, claimWindowMs = 300 000, onLineEvent? }`, см. [Парковка](#парковка-acquireorpark-bullmq). Без неё `claim`/`park` — отказ, а `release` никому слот не передаёт. С ней каждый захват экземпляра (`acquire`, `reserve`, `withSlot`, `acquireMany`, `acquireWaiting`) стоит за запаркованными записями группы |
| `onGroupEvent(group, event)` | — | паузы: `paused` (с `until`) и `resumed` (`expired: true`, когда пауза кончилась сама и этот экземпляр нашёл её истёкшей). Исключения глушатся, как у `onOutcome` |

Клиенту нужен только `eval(script, numKeys, ...args)` (`GroupConcurrencyRedis`).

| Метод | Ответ | Заметки |
|---|---|---|
| `acquire(group, holder, { limit, ttlMs })` | `'acquired' \| 'held' \| 'limit' \| 'paused'` | тот же держатель снова → `held`, лишний слот не тратится, срок продлевается. Просроченные держатели снимаются тем же вызовом |
| `acquireDetailed(group, holder, slot)` | `{ outcome, retryAfterMs }` | `retryAfterMs` при `limit` — **худший случай**: когда освободится слот, если ни один держатель не снимет свой и не продлит (тот держатель, чьё истечение действительно открывает слот, и когда потолок снизили). `null` — исход не `limit` или группа закрыта (`limit: 0`) |
| `reserve(group, holder, slot)` / `reserveDetailed` | как выше | как `acquire`, но слот, который держатель уже держит, **не** продлевает: короткий резерв на подготовку не должен укорачивать аренду идущей работы |
| `withSlot(group, holder, slot, work, wait?)` | `{ outcome: 'acquired' \| 'held', value } \| { outcome: 'limit' \| 'paused', retryAfterMs }` | занять, выполнить `work(signal)` с продлением каждые `ttlMs / 3`, снять в `finally`. С `wait` сначала ждёт слота (см. ниже); `signal` ожидания отменяет только ожидание, и отменённое ожидание работу не запускает |
| `acquireWaiting(group, holder, slot, { timeoutMs, signal?, pollMs? })` | `{ outcome, retryAfterMs }` | встать в очередь (порядок прихода) и проснуться по `release`; `limit` по таймауту или отмене, в том числе когда отмена пришла, пока летела попытка, выигравшая слот (этот слот сразу снимается) |
| `acquireMany(holder, [{ group, limit }, …], ttlMs)` | `{ outcome, retryAfterMs, blockedBy }` | один скрипт, всё или ничего; отказ не меняет ничего, даже сроков уже занятых слотов. Снимать — `release` по каждой группе |
| `heartbeat(group, holder, ttlMs)` | `boolean` | продлевает только **живой** слот (`ZADD XX`); после истечения или `clear` возвращает `false` и ничего не занимает |
| `release(group, holder)` | `boolean` | идемпотентно; будит первого живого ожидающего; с `line` ещё будит имеющих право голов очереди группы (в фоне) |
| `claim(group, holder, { limit, ttlMs, maxLineLength? }, entry?)` | `{ outcome, retryAfterMs, position, seq }` | захват с учётом очереди [парковки](#парковка-acquireorpark-bullmq): свободный слот сначала достаётся очереди (по приоритету, FIFO внутри приоритета); с `entry` (`{ ticket, safetyDelayMs, priority? }`) получивший отказ встаёт в очередь, если в ней меньше `maxLineLength` записей (иначе `full`) |
| `park(group, holder, { seq, limit, safetyDelayMs })` | `{ position, woke }` | подтверждает запись, когда держателя уже можно разбудить; заново проверяет ёмкость; `woke` — сколько пробуждений запущено (они идут в фоне) |
| `unpark(group, holder, seq?)` | `boolean` | уйти из очереди (с проверкой `seq`) и разбудить следующего |
| `withAcquiredSlot(group, holder, taken, ttlMs, work)` | значение работы | работа в слоте, уже взятом `claim`/`acquireOrPark`, с исходом захвата: продление, прерывание при потере; освобождение в `finally` после `acquired`, после `held` — нет (это слот другого запуска) |
| `wakesSettled()` | `Promise<void>` | ждёт идущие пробуждения (каждое не дольше `promoteRetryMs`): перед закрытием соединений, которыми пользуется будящий |
| `line(group)` / `lineSummary({ maxGroups })` / `sweepLines({ maxGroups, lease? })` | снимок / итоги / итог вызова | очередь одной группы; итоги примерно по `maxGroups` группам префикса (целые страницы индекса; курсор сохраняется, так что вызовы подряд обходят индекс по кругу, а `sampled` говорит, сколько прочитано), а `oldestAgeMs` в каждом вызове точный по всем группам префикса (индекс голов, который ведут скрипты очередей, `<prefix>~lh`); один вызов лечения примерно по `maxGroups` группам индекса (`cycleDone`, когда курсор прошёл круг; с `lease` сначала берёт аренду обхода префикса и отвечает `skipped`, если её держит другой; `LineSweeper` делает полный круг за проход) |
| `pause(group, { forMs? })` | `{ group, since, until }` | ни одного нового слота в группе ни по одному пути до `resume` (или `forMs` по времени Redis); идущие держатели сохраняют слоты, см. [Пауза группы](#пауза-группы) |
| `resume(group)` | `boolean` | снимает паузу; с `line` голова очереди группы, которой положены слоты, будится сразу; `true` — этот вызов снял действующую паузу (`false` — для паузы со сроком, который уже истёк: о её окончании всё равно сообщается и очередь будится, см. [Пауза группы](#пауза-группы)) |
| `paused(group)` / `pausedGroups()` | `GroupPause \| null` / `GroupPause[]` | пауза одной группы; все группы префикса на паузе (для эксплуатации). `pausedGroups` заодно снимает и сообщает паузы, чей срок прошёл |
| `count(group)` | `number` | живые держатели |
| `holders(group)` | `{ holder, expiresInMs }[]` | живые держатели по сроку |
| `clear(group)` | `number` | снять всех держателей (зависшие слоты после инцидента). Работающие держатели теряют слоты, и пока они доделывают, потолок превышен |

`limit` — целое ≥ 0 или `Infinity`: `0` закрывает группу, `Infinity` снимает потолок (держатели всё равно учитываются). `ttlMs` — целое в `(0, 2³¹ − 1]` (предел таймера Node; большее значение молча стало бы 1 мс). Исходы — `ACQUIRE_OUTCOME.acquired | held | limit | paused` (и `full` у `claim`); получен ли слот, проверяйте `isAdmitted(outcome)` или `isAdmitted(result)` (он сужает результат `withSlot` до варианта с `value`), а не `outcome === ACQUIRE_OUTCOME.limit`: с 0.13.0 отказов два, и такая проверка примет `paused` за слот. Со строками не сравнивайте (копия строк у вызывающего — второй словарь той же величины). Ошибка Redis — исключение, а не `false`. Пустая группа или держатель, `ttlMs ≤ 0` и дробный или отрицательный `limit` — отказ до Redis.

```ts
  // The same with explicit acquire/release.
  const outcome = await slots.acquire(tenantId, jobId, { limit: 3, ttlMs: 10 * 60_000 });
  if (!isAdmitted(outcome)) {
    return;
  }
  try {
    // ... work; renew long work with: await slots.heartbeat(tenantId, jobId, 10 * 60_000)
  } finally {
    await slots.release(tenantId, jobId);
  }
```

#### Почему множество держателей, а не счётчик

Счётчик `INCR`/`DECR` нельзя сделать идемпотентным. Снятие упавшей попытки приходит из нескольких мест (её `finally`, обработчик `failed` у Worker, защита, которая освобождает слот перед повтором), и один лишний `DECR` отдаёт слот, который никто не освобождал. Обработчик `stalled` и сам по себе снимает лишнее: BullMQ сообщает о зависании каждой задачи, которая была в `active` у умершего воркера, в том числе о задачах, выбранных у потолка и не взявших слот, а задача, которую BullMQ счёл зависшей, пока она ещё работает (обработчик занял процессор и не успел продлить блокировку, по [документации BullMQ](https://docs.bullmq.io/guide/workers/stalled-jobs)), дойдёт ещё и до своего `finally`. В полном сценарии на BullMQ из [`repro/`](./repro/README.md) счётчик, который снимает только в `finally` и в обработчике `stalled`, при потолке 3 доходил до 6, 6, 6, 5 и 5, когда воркер умирал в первой волне выборки с забранными, но не впущенными задачами, и от 3 до 5 при более поздней смерти; с обработчиком `failed` и защитой перед повтором — от 5 до 12 в каждом раунде при любом моменте смерти. Замер на живом Redis: при потолке 3 работало 5 задач, и в логе не было ни строки; [`repro/counter-vs-holders.ts`](./repro/counter-vs-holders.ts) это воспроизводит. Защита «не уходить ниже нуля» не помогает: счётчик остаётся в допустимом значении, а слоты двух работающих задач уже розданы.

Здесь группа — ZSET держателей, очко — дедлайн слота:

| Операция | Свойство |
|---|---|
| `acquire` | повторный захват тем же держателем возвращает `held` и слот не тратит; просроченные держатели снимаются тем же вызовом |
| `release` | `ZREM` идемпотентен: повтор ничего не отдаёт |
| `heartbeat` | продлевает только **живой** слот (`XX`); после снятия возвращает `false` и мимо потолка слот не занимает |
| упавший держатель | освобождает слот по сроку, а не никогда |
| ключ группы | истекает вместе с самым поздним держателем: группы задаются внешним вводом, и без срока ключи копились бы |

Время берётся из `TIME` первичного узла Redis, а не из часов воркера, поэтому экземпляры воркера с расходящимися часами согласны в каждом сроке. Это настенное время, а не монотонные часы: шаг часов на хосте Redis или переключение на реплику с другими часами сдвигает все сроки разом. Все решения — атомарные скрипты Lua.

#### Подсказки повтора: `acquireDetailed`, `reserveDetailed`

При `limit` `retryAfterMs` — **худший случай**: через сколько мс освободится слот, если ни один держатель не снимет свой и не продлит (время сервера Redis), то есть сколько слот возвращается после смерти держателей. Считается по тому держателю, чьё истечение действительно открывает слот: при потолке ниже числа держателей (потолок снизили на ходу) это не первый, а `ZCARD − limit + 1`-й держатель. С продлением (`withSlot`) дедлайн держателя всё время сдвигается на `ttlMs` вперёд, и подсказка почти всегда равна полной аренде: замер (200 работ, потолок 10, работа 20 мс, `ttlMs` 30 с) — подсказка p50 29 996 мс при фактическом ожидании слота p50 560 мс. Ждать по подсказке — терять пропускную способность на порядки; повторяйте с экспоненциальной задержкой от малого значения (`acquireOrDelay`). `null` — исход не `limit` или группа закрыта (`limit: 0`): по сроку она не откроется никогда. `acquire`/`reserve` возвращают просто строку исхода.

`reserve` держит слот на подготовку: как `acquire`, но слот, который держатель уже держит, **не** продлевает (`held`, срок прежний). Резерв короче рабочей аренды, и продление им укоротило бы слот идущей работы (например, планировщик, который на каждом обходе резервирует и группу, где работа уже идёт). После подготовки переведите слот на рабочую аренду обычным `acquire`.

#### `withSlot` и потеря слота

Слот считается потерянным, если продление ответило «слота нет» **или** продление не подтверждено `ttlMs − ttlMs/10` с *момента отправки* последнего подтверждённого (свой таймер, монотонные часы `performance.now()`). Запрос в замёрзшую сеть не отвечает ни успехом, ни отказом — ни с `maxRetriesPerRequest: null` (его требует BullMQ), ни с умолчаниями ioredis, — а отсчёт от отправки — безопасная сторона: Redis поставил срок не раньше отправки, а время ответа опаздывает на RTT в небезопасную сторону. Прежняя проверка, срабатывавшая только на неудачном продлении, там не исполнялась: через замерзающий TCP-прокси она давала двух держателей при потолке 1 ([`with-slot.partition.redis.spec.ts`](./src/group-concurrency/with-slot.partition.redis.spec.ts)). При потере `signal` работы прерывается `SlotLostError` (`group`, `holder`, `reason`). Прерывание кооперативное: работа, которая не слушает сигнал, продолжается без слота, и в группе может работать на одну больше потолка, пока эта работа не остановится. Если работа всё равно вернула значение, `withSlot` **отклоняется** с `SlotLostDuringWorkError` (подкласс; значение — в `.value`, потеря — в `.cause`): `acquired` значит «вся работа шла под слотом». Продления single-flight (офлайн-очередь клиента их не копит и не выпускает залпом после возвращения сети), а снятие в `finally` ждёт не дольше, чем слот ещё может существовать в Redis: `ttlMs` от отправки последнего подтверждённого продления, то есть после потери — не больше запаса потери (`ttlMs/10`). Через замёрзшую сеть слот на 3 с до 0.12.0 отклонялся через 3 с после потери, теперь — в пределах 0.5 с; снятие всё равно отправляется и дойдёт, если сеть вернётся. При исходе `held` (слот уже держал этот же держатель) `withSlot` продлевает его, но не снимает.

**id держателей обязаны быть уникальны во всей системе.** У двух очередей с одним префиксом id задач пересекаются; берите `` `${queue.name}:${job.id}` ``. Зависшая задача, повторённая на втором воркере, пока первый ещё работает, — тот же держатель: вторая копия своего слота не берёт, а когда первая снимает слот, в группу может войти ещё одна задача, пока вторая копия работает. BullMQ продлевает блокировки всех задач Worker'а одним таймером, поэтому Worker с занятым циклом событий пропускает их все сразу: превышение может дойти до числа задач этой группы, которые выполнял Worker (до потолка, то есть до двукратного потолка в сумме). Если это неприемлемо, включите в держателя токен лока задачи; восстановленная задача тогда ждёт, пока истечёт слот зависшей попытки.

#### Ожидание вместо опроса

Ожидающие встают в очередь группы (ZSET, порядок прихода); `release` публикует имя первого *живого* ожидающего (ожидающие с истёкшей регистрацией снимаются до выбора), так что освободился один слот — просыпается один. Свободный слот достаётся ожидающим по порядку: держатель берёт его, только если его место в очереди меньше числа свободных слотов, — пришедший позже ждущего не перехватывает. Слот, освобождённый по сроку или `clear`, ничего не публикует, и его подхватывает страховочная перепроверка (`pollMs`, по умолчанию 1 000 мс, не больше `2³¹ − 1` и не позже подсказки). Регистрация ожидающего живёт три перепроверки, поэтому умерший ожидающий не держит очередь. По `timeoutMs` или отменённому `signal` исход — `limit`, и ожидающий сразу уходит из очереди; уже отменённый `signal` возвращает `limit`, не обращаясь к Redis, а отмена, пришедшая, пока летела попытка, выигравшая слот, возвращает этот слот (через `release`) и тоже отвечает `limit`. Ожидающий, который уходит, когда слоты свободны, передаёт побудку ожидающим, которые теперь имеют на них право: `release` публикует только голове, и голова, ушедшая сразу после него, раньше оставляла следующего ждать перепроверки (980 мс при `pollMs` 1 000). Неудачная подписка (`subscriber` отключился) не запоминается: следующее ожидание подписывается заново.

- `subscriber` — отдельное соединение (`redis.duplicate()`): соединение в режиме подписки других команд не принимает.
- Обычный `acquire` очередь не соблюдает — смешивать можно, но порядок тогда держится только среди ожидающих.
- `release` — скрипт (снять и разбудить первого ожидающего), а не голый `ZREM`: клиенту нужен только `eval` (и `evalsha`, если он есть).

```ts
// Waiting for a slot needs a dedicated subscriber connection.
const slots = new GroupConcurrency(redis, { prefix: '{myapp}:slots', subscriber: redis.duplicate() });
```

```ts
export async function waitForSlot(group: string, holder: string): Promise<unknown> {
  // Queue up and be woken by `release` instead of polling; `limit` after 60 s.
  const result = await slots.withSlot(group, holder, { limit: 3, ttlMs: 30_000 }, async () => 'done', {
    timeoutMs: 60_000,
  });
  return isAdmitted(result) ? result.value : null;
}
```

#### Несколько групп сразу

```ts
  // All or nothing: a refusal in one group changes nothing in the others.
  const taken = await slots.acquireMany(
    holder,
    [
      { group: `project:${projectId}`, limit: 1 },
      { group: `tenant:${tenantId}`, limit: 5 },
    ],
    30_000,
  );
```

Отказ хоть одной группы не меняет **ничего** — ни новых слотов, ни сроков уже занятых (иначе отказавший держал бы слоты в группах, где не работает). `blockedBy` — упёршиеся группы; `retryAfterMs` — максимум по ним (освободиться должны все), `null` — если среди них есть закрытая. Повтор группы в списке — отказ до Redis. В Redis Cluster ключи одного скрипта обязаны лежать в одном слоте, поэтому префиксу нужен хэш-тег (`{app}:project-slots`), иначе Redis ответит `CROSSSLOT`; все скрипты пакета берут ключи только из `KEYS`. Тег проверяется по правилу самого Redis (от первой `{` до следующей `}`, пусто — тега нет), поэтому `app{}{t}` и `{}x{t}` отвергаются в конструкторе, хотя `{t}` в них есть: Redis хэшировал бы весь ключ.

#### Пауза группы

`pause(group, { forMs? })` останавливает группу: с этого момента ни один путь не выдаёт в ней нового слота — `acquire`, `reserve` и их `Detailed`-версии, `withSlot`, `acquireMany` (одна группа на паузе отказывает всему набору, ничего не берётся), `acquireWaiting`, `claim`, а освобождение, `park`, `unpark` и обход не будят ни одной ещё не разбуженной задачи из очереди группы. Задачи, разбуженные до паузы, проверяются дальше так же, как без паузы (каждая проверка, застающая задачу в пути, продлевает её окно), поэтому разбуженная задача, которая ждёт в своей очереди BullMQ дольше `claimWindowMs`, сохраняет место; когда она приходит, получает `paused` и снова встаёт на то же место. Каждый отвечает `paused` — отдельным исходом: `limit` освобождается, когда уходит держатель, `paused` — только по `resume` или по окончании паузы, и `retryAfterMs` говорит, когда это будет (`null` — срока нет). Пауза никогда не отменяет работу: идущие держатели сохраняют слоты, продлевают их (`heartbeat`, аренда `withSlot` и `withAcquiredSlot`) и освобождают; повторный захват держателем отвечает `held`. Ждущие `acquireWaiting` сохраняют места и ждут дальше; `acquireOrDelay` переносит задачу в `delayed`, не тратя попытку, как у потолка; `acquireOrPark` ставит её в очередь по порядку. `resume(group)` сразу будит голову очереди, которой положены слоты (если у экземпляра есть `line`), и первого ждущего (взявший слот будит следующих); работает и без `line` — тогда очередь передаётся следующим освобождением, захватом или обходом.

```ts
export async function maintenance(tenantId: string): Promise<void> {
  // No new slot for the tenant by any path; running jobs finish, parked jobs keep their places.
  await slots.pause(tenantId, { forMs: 30 * 60_000 });
  // ... the maintenance
  // The entitled heads of the tenant's line are woken at once.
  await slots.resume(tenantId);
}
```

**Срок паузы необязателен, и пауза видна в обоих случаях.** Забытая пауза останавливает арендатора без единой ошибки, поэтому по умолчанию паузу заканчивает только `resume` (как в BullMQ), а вместо срока по умолчанию пауза измеряется: `lineSummary()` отдаёт `pausedGroups` и `oldestPauseAgeMs`, а `lineToPrometheus` выводит их как `_paused_groups` и `_oldest_pause_age_seconds` (без меток на группу) — ставьте сигнал на возраст. `forMs` заканчивает паузу сама через столько времени по часам Redis, и это окончание тоже не молчаливое: первый же вызов после него, который встречает истёкшую паузу, — `pausedGroups()`, `lineSummary()`, `sweepLines()` (проход `LineSweeper`), `resume(group)` или новый `pause(group)` — снимает её и один раз сообщает `resumed` с `expired: true` через `onGroupEvent`. Обход и `resume` передают очередь группы дальше; `resume` при этом отвечает `false` (пауза уже закончилась), а новый `pause` начинает новую паузу после этого сообщения. В сам момент окончания паузы со сроком очередь никто не будит: ждущие перепроверяют в этот момент (их `retryAfterMs`), запаркованные задачи будит следующий обход, освобождение, захват или парковка в группе. `paused(group)` и `pausedGroups()` отвечают, кто на паузе, с какого и до какого момента (`{ group, since, until }`, время Redis). Паузы живут в двух ключах на префикс (`<prefix>~pu`, `~ps`) в слоте хеш-тега префикса; захват читает паузу своей группы одним `ZSCORE`. Экземпляр на 0.12 и старше паузы не видит (см. [обновление на ходу](#обновление-на-ходу-с-012)).

### `GroupRateLimit`

```ts
// 60 calls per minute per API key, bursts up to 60.
const rate = new GroupRateLimit(redis, { prefix: 'myapp:rate' });
export async function callApi(apiKey: string): Promise<boolean> {
  const taken = await rate.take(apiKey, { limit: 60, intervalMs: 60_000 });
  // For a rate the hint is exact: a token is available in exactly retryAfterMs (unless someone else takes it).
  return isAdmitted(taken.outcome);
}
```

`take(group, { limit, intervalMs }, cost = 1)` — ведро токенов ёмкостью `limit`, равномерно пополняемое за `intervalMs`, по часам сервера. Внешние API ограничивают *темп*, а не параллельность: потолок одновременных задач 3 всё равно пропустил бы сотню коротких вызовов в секунду. Ответ — `AcquireResult` с `exact: true`, поэтому `acquireOrDelay` откладывает ровно на подсказку, а не по экспоненте. Взятый токен не возвращается. Ключ ведра живёт до полного наполнения, поэтому ключи из внешнего ввода не копятся. `cost` — целое в `[1, limit]` (большая цена ждала бы вечно). Отказ ничего не пишет в Redis (ни грязных ключей, ни AOF, ни репликации от горячей группы с отказами); выдача пишет состояние в целых микросекундах, и взятие ровно через `retryAfterMs` проходит (до 0.12.0 примерно одно из 50 таких взятий получало ещё один отказ с подсказкой 1 мс). Состояние держит и старое поле `ts`, так что реплики старой версии читают его во время поэтапного обновления.

### `FairShare`

```ts
// One pool of 20 workers; a big tenant cannot starve the small ones that are waiting.
const pool = new FairShare(redis, { prefix: 'myapp:pool' });
export async function inPool(tenantId: string, jobId: string, weight: number): Promise<void> {
  const taken = await pool.acquire('scans', tenantId, jobId, { poolLimit: 20, ttlMs: 60_000, weight });
  if (!isAdmitted(taken.outcome)) {
    return;
  }
  try {
    // ... work
  } finally {
    await pool.release('scans', tenantId, jobId);
  }
}
```

`acquire(pool, group, holder, { poolLimit, ttlMs, weight = 1, waitTtlMs = 60_000, pending? })` → `{ outcome, retryAfterMs, share, held }`. Доля группы — `max(1, ⌊poolLimit · weight / Σ весов активных групп⌋)`; активные — те, у кого есть держатели, и те, кому недавно отказали (`waitTtlMs`). Группа получает слот, если пул не полон и она ниже своей доли, либо если ни одна *ждущая* группа не ниже своей доли — свободное не простаивает, и одна группа может занять весь пул, пока другим не нужно. Вытеснения нет: лишнее отдаётся по мере завершения работ. Ставьте `waitTtlMs` не меньше интервала повтора задач группы (`maxDelayMs` у `acquireOrDelay`), иначе группа «пропадает» между повторами, и крупная занимает пул целиком. Ждущая группа остаётся ждущей и после выдачи, пока не наберёт свою долю, так что крупная группа не заполняет пул сразу за её первым слотом (до 0.12.0 она переставала ждать на первой выдаче, и группа с долей 8 могла остаться с 1); раньше она перестаёт ждать, когда истекает её ожидание или когда вызывающий говорит, что это её последняя задача (`pending: 1` — сколько задач группы ждут слота, включая эту). Группе, чьи первые слоты пришли из пула со свободным местом, ни разу не отказывали, и ничто не говорит, что ей нужно больше: передайте `pending` больше 1, и выдача ниже доли сделает её ждущей на `waitTtlMs`. Без `pending` группа, чья работа кончилась ниже доли, не даёт другим брать сверх их долей, пока не истечёт `waitTtlMs`, так что свободные слоты могут столько же простаивать. `retryAfterMs` — когда причина отказа может уйти без чужих действий: при полном пуле — когда истечёт столько держателей, что освободится слот; при отказе из-за доли ждущей группы — когда истечёт ожидание последней такой группы или раньше, когда истечёт столько своих держателей, что группа окажется ниже доли.

Есть также `release(pool, group, holder)`, `holders(pool)`, `heartbeat(pool, group, holder, ttlMs)` (продлевает живой слот; `false`, когда его нет, — там, где повторный `acquire` молча взял бы новый) и `withSlot(pool, group, holder, slot, work)` — та же аренда, что у `GroupConcurrency.withSlot`: продление каждые `ttlMs / 3`, сигнал работы прерывается `SlotLostError` при потере, `SlotLostDuringWorkError`, если работа вернулась после потери, освобождение в `finally` только для `acquired`, не дольше, чем слот ещё может существовать. `onOutcome(group, outcome, pool)` в настройках видит каждый захват. У `FairShare` нет ожидания слота (`acquireWaiting`), очереди и парковки: `acquireOrPark` принимает `GroupConcurrency`; с пулом используйте `acquireOrDelay`. В 0.13.0 их нет, и они не планируются: пакет — набор для эксплуатации BullMQ с открытым кодом, а очередь «кто первый» для пула была бы новой функцией планирования поверх доли (как и поочерёдная выдача между арендаторами и пачки, которых в пакете тоже нет). Для порядка «кто первый» внутри группы используйте `GroupConcurrency` с `line`. В Redis Cluster префиксу нужен хэш-тег (один скрипт берёт три ключа).

### `acquireOrDelay` (`/bullmq`)

```ts
    const holder = `${job.queueName}:${job.id}`;
    // At the limit the job goes to `delayed` with exponential backoff (no attempt spent).
    await acquireOrDelay(job, token, () =>
      slots.acquireDetailed(job.data.tenantId, holder, { limit: 3, ttlMs: 60_000 }),
    );
```

`acquireOrDelay(job, token, acquire, options?)` принимает любой захват с подсказкой (`acquireDetailed`, `reserveDetailed`, `acquireMany`, `GroupRateLimit.take`, `FairShare.acquire`) и возвращает исход успеха. При отказе — `limit` или `paused` (группа на паузе; подсказка — окончание паузы, а без срока задержку ограничивает `closedGroupDelayMs`) — вызывает `job.moveToDelayed(now + delay, token)` и бросает `DelayedError` BullMQ: задача не проваливается и попытку не тратит.

Задержка — `minDelayMs · 2ⁿ`, где `n` — число прежних отсрочек этой задачи (`attemptsStarted − attemptsMade − 1`), с потолком в меньшее из `maxDelayMs` и подсказки (для закрытой группы — `closedGroupDelayMs`), плюс случайная добавка в `[0, max(jitterMs, delay · jitterFraction))`: разброс растёт с задержкой, иначе задачи одной волны просыпались бы толпой. Точная подсказка (`GroupRateLimit`) берётся как есть. Прежние версии брали задержкой саму подсказку, а с продлением она ≈ полная аренда: каждая упёршаяся задача ждала ~30 с при слотах, свободных через миллисекунды (см. [Производительность](#производительность)).

| Настройка | По умолчанию (`DELAY_ON_LIMIT_DEFAULTS`) |
|---|---|
| `minDelayMs` | 100 |
| `maxDelayMs` | 60 000 |
| `closedGroupDelayMs` | 60 000 |
| `jitterMs` | 250 |
| `jitterFraction` | 0.25 |
| `maxTotalWaitMs` | не задан; если задан, задача, ждущая дольше с момента **создания** (`job.timestamp`, то есть вместе со своей `delay`), проваливается с `UnrecoverableError` |
| `now`, `random` | `Date.now`, `Math.random` (для тестов) |

- Каждая отсрочка — новый *старт* задачи: `attemptsStarted` растёт, поэтому `maxStartedAttempts` Worker'а считает и отсрочки — оставьте на них запас или не задавайте его. `attemptsMade` не меняется.
- Каждая отсрочка стоит выборки и переноса обратно. В замере из раздела [Производительность](#производительность) (200 задач, потолок 10, медиана 5 прогонов) 360 отсрочек заняли 762 скрипта захвата и 1 530 скриптов BullMQ; ожидание вместо отсрочек для тех же задач — 700 и 460, то есть одна отсрочка стоит около одного захвата и трёх скриптов BullMQ. Группа с большим бэклогом занимает Worker'ы выборкой своих задач, и задачи других групп, стоящие за ними в `wait`, стартуют позже.
- Задержка растёт по отсрочкам самой задачи: задача, которая ждёт дольше, проверяет слот реже (до `maxDelayMs`), чем свежая, поэтому задачи одной группы стартуют не в порядке прихода, и старая задача может ждать за новыми. Если порядок внутри группы важен, паркуйте ([`acquireOrPark`](#парковка-acquireorpark-bullmq): очередь на группу, FIFO внутри приоритета, задача уходит из воркера), ждите (`withSlot` с `timeoutMs` обслуживает ожидающих в порядке прихода, но задача, ждущая внутри обработчика, держит свой слот параллельности Worker'а и свой лок) или берите группы BullMQ Pro.
- `maxTotalWaitMs` считается от создания: задача с `delay: 10 мин` и потолком 5 мин проваливается на первой же отсрочке.
- Неверные настройки и пустой `token` отвергаются **до** захвата (без токена BullMQ подставил бы `'0'`, и `moveToDelayed` пропустил бы проверку лока). Отказ `moveToDelayed` (лок потерян) пробрасывается как есть.
- `delayResolver(options)(retryAfterMs, delaysSoFar)` открывает расчёт задержки.
- У вызовов Redis нет своего дедлайна: клиент с `maxRetriesPerRequest: null`, которого требует BullMQ, держит команды вечно, пока Redis недоступен. Дайте ограничителю свой клиент с `commandTimeout`.
- Задача — структурный тип (`moveToDelayed`), а не `Job` из BullMQ: у проекта своя копия bullmq.

### Парковка: `acquireOrPark` (`/bullmq`)

Включаемая отдельно замена цикла «взять, потом отложить» из `acquireOrDelay`. Задача у потолка своей группы **паркуется**: уходит из воркера (не держит ни слот параллельности Worker'а, ни лок), ждёт в `delayed` BullMQ с длинной страховочной задержкой и держит место в очереди своей группы рядом с её держателями: по приоритету (собственному приоритету задачи в BullMQ, FIFO внутри одного приоритета). Освобождение передаёт свободный слот первой запаркованной задаче, продвигая её (`Job#promote`, один скрипт BullMQ). Пока разбуженная задача в пути, слот **закреплён** за ней: вызывающий, которого нет в очереди, получает отказ (`claim` допускает по месту в очереди; `acquire` и остальные захваты экземпляра с `line` считают живые записи очереди), а разбуженная задача берёт слот, когда воркер её выберет. Единственное исключение — приоритет: захват со строго более высоким приоритетом, чем у разбуженной задачи, стоит впереди неё и берёт слот, а разбуженная задача снова встаёт на своё место (см. *Строгий приоритет* ниже). Фантомный держатель не пишется: закрепление — это сама запись, и оно кончается, когда задача берёт слот, когда её находят исчезнувшей или когда запись теряет место.

```ts
// The line wakes a parked job by promoting it in its queue: list every queue whose jobs park here.
const slots = new GroupConcurrency(new Redis({ commandTimeout: 5_000 }), {
  prefix: '{myapp}:tenant-slots',
  line: { wake: bullmqWaker([reports]) },
});
// Heals what no release wakes: a slot freed by expiry (a dead holder), a raised limit, a lost wake.
const sweeper = new LineSweeper(slots);
sweeper.start();
```

```ts
    const group = job.data.tenantId;
    const holder = `${job.queueQualifiedName}:${job.id}`;
    // At the limit the job parks (delayed, no attempt spent) and is woken in its turn.
    const taken = await acquireOrPark(job, token, {
      slots,
      group,
      holder,
      slot: { limit: 3, ttlMs: 60_000 },
    });
    // Work in the slot that acquireOrPark took: renewed every 20 s, released in `finally` if `taken` is
    // `acquired` (on `held` the slot is another run's of the same job, and that run releases it).
    await slots.withAcquiredSlot(group, holder, taken, 60_000, async (signal) => {
      signal.throwIfAborted();
      // ... the work, listening to `signal`
    });
```

**Как задача паркуется.** `acquireOrPark(job, token, { slots, group, holder, slot }, options?)`:

0. Два случая никогда не паркуются, поэтому их захват ни в какую очередь не встаёт (ни записи, ни события `parked`, некого будить): предел ожидания `maxTotalWaitMs` исчерпан — последний захват, а при отказе задача проваливается с `UnrecoverableError`; или запуск уже держит слоты, взятые через `acquireOrPark` в других группах, — при отказе они возвращаются, и задача откладывается с отсрочкой `acquireOrDelay` (одна группа на запуск, см. ограничения). В обоих случаях запись от прежней парковки задачи в этой группе удаляется.
1. `slots.claim(group, holder, slot, { ticket, safetyDelayMs, priority })`. Свободный слот сначала достаётся очереди: вызывающий берёт его, только если группа не на паузе и его место в очереди меньше числа свободных слотов; тот, кого в очереди нет, стоит за всеми записями своего или более высокого приоритета. Допущен — возвращается `acquired` (или `held`); отказ (`limit` или `paused`) — тот же скрипт ставит задачу в очередь или оставляет ей место (переводя на её текущий приоритет), если она уже там; в очередь, где уже `slot.maxLineLength` записей, новая не встаёт (`full`: задача вместо этого откладывается с `backoff` или проваливается при `failWhenFull`). Запись принадлежит ЗАДАЧЕ (её билету: очередь и id), а не строке держателя: задача, вернувшаяся под другим держателем (деплой сменил формат), место сохраняет. Задача ждёт в одной очереди за раз: постановка в очередь убирает её запись из очереди другой группы (группа вычисляется из данных, которые изменились).
2. `job.moveToDelayed(now + safetyDelayMs, token)`: задача отпускает лок и становится доступной для продвижения. Если перенос падает не из-за потерянного лока, запись убирается до того, как ошибка пробрасывается дальше: задача уходит в отсрочку повтора, и очередь не должна продвинуть этот повтор раньше времени.
3. `slots.park(group, holder, { seq, … })` подтверждает запись и заново проверяет ёмкость: слот, освободившийся между шагами 1 и 3, будит задачу сразу (пробуждение, пришедшее, пока задача ещё была активна, застало её «в пути» и оставило запись).
4. `DelayedError` BullMQ: Worker не тратит попытку.

**Пауза, ограничение длины и приоритеты** (0.13.0). Задачи группы на паузе встают в очередь по порядку, и ни одна не будится до `resume`, который сразу будит голову, которой положены слоты; задача, разбуженная до паузы, сохраняет место на всё её время ([Пауза группы](#пауза-группы)). Ограничение длины передаётся вместе с потолком, в каждом вызове, потому что, как и потолок, принадлежит группе (тарифу арендатора): `slot.maxLineLength`. Оно проверяется внутри скрипта, добавляющего запись, поэтому держится при одновременных захватах; запись, уже стоящая в очереди, сохраняет место, если ограничение опустили ниже длины очереди, а отказ сообщается событием очереди `full`. Приоритет — `opts.priority` задачи (соглашение BullMQ: целое от 0 до 2²¹, 0 — без приоритета, раньше всех; дальше меньшее число раньше) или `options.priority`. Приоритеты стоят только тех записей, у которых они есть: очередь, у всех записей которой приоритет 0, не держит порядка с приоритетами и выполняет команды 0.12.0; порядок (`<prefix>~lp:<group>`) хранит только записи с приоритетом выше 0, поэтому первая такая запись создаёт его одной командой, а удаление последней удаляет его, какой бы длинной ни была очередь, и запись с приоритетом 0 за записями с приоритетами находится поиском по очереди, логарифмическим по расстоянию, без прохода по ней ([Производительность](#производительность)).

```ts
export const capped = new Worker<ReportJob>(
  'reports',
  async (job, token) => {
    const group = job.data.tenantId;
    const holder = `${job.queueQualifiedName}:${job.id}`;
    // At most 1 000 parked jobs per tenant: past that a job waits with acquireOrDelay's backoff instead
    // (or fails with `failWhenFull: true`). The line takes the job's own BullMQ priority (job.opts.priority).
    const taken = await acquireOrPark(job, token, {
      slots,
      group,
      holder,
      slot: { limit: 3, ttlMs: 60_000, maxLineLength: 1_000 },
    });
    await slots.withAcquiredSlot(group, holder, taken, 60_000, async (signal) => {
      signal.throwIfAborted();
    });
  },
  { connection, autorun: false },
);
```

Работайте в слоте через `withAcquiredSlot(group, holder, taken, ttlMs, work)`, передавая исход: после `acquired` он освобождает слот в `finally` при успехе, ошибке и потере; после `held` только продлевает. `held` значит, что слот был у этого держателя ещё до захвата — у другого запуска той же задачи (BullMQ отдал зависшую задачу второму воркеру, пока первый ещё работает), — и освобождение отдало бы чужой слот, как и в `withSlot`.

**Кто будит и как разбуженная задача сохраняет место.** Передают слот: каждый `release` у `GroupConcurrency` с `line` (в том числе внутри `withAcquiredSlot` и `withSlot`), допущенный захват (следующим, имеющим право, когда свободно несколько слотов), постановка в очередь и `LineSweeper` (каждые 5 с, полный круг по индексу очередей за проход, по `maxGroups` групп за вызов). Пробуждения идут в фоне: `claim`, `park`, `unpark` и `release` возвращаются, как только ответил Redis группы, а у каждого пробуждения есть `promoteRetryMs` на ответ (зависший будящий — Redis очереди недоступен — даёт `wake-failed` и вызывающего не держит; `slots.wakesSettled()` дожидается идущих пробуждений перед закрытием соединений). Разбуженная запись помечается. Пробуждение, которое ничто не подтвердило (будящий упал, процесс умер между скриптом и пробуждением), повторяется через `promoteRetryMs`. Если пробуждение задачу сдвинуло, запись дальше только **проверяется** — `getJobState`, без promote — через `promoteRetryMs`, затем с удваивающимся интервалом до `claimWindowMs / 2`, и каждая проверка, застающая задачу в ожидании, в `prioritized` или активной, **продлевает** её окно: задача глубоко в общей очереди ожидания сохраняет место, сколько бы она там ни простояла. Проверка, нашедшая задачу удалённой, завершённой или проваленной, убирает запись и будит следующую. Ушедшие записи разбираются раундами, а не по одной: пробуждения раунда идут параллельно, ушедшие снимаются одним скриптом на каждые 500, который один раз передаёт слот и заодно возвращает записи за имеющими право для упреждающей проверки (`wake(ticket, { confirmed: true })`, чтение состояния; вдвое больше, чем нашлось ушедших, до 500), так что 2 000 удалённых задач перед живой стоят не больше 16 скриптов снятия вместо 2 000 последовательных обменов (обход ждёт не больше 32 раундов, остальное доделывается в фоне). Одновременно идёт не больше `line.wakeConcurrency` пробуждений и проверок экземпляра, поэтому поднятый потолок при длинных очередях не запускает тысячи promote разом; нашедшая её снова отложенной чем-то, кроме очереди (отсрочка повтора после упавшего запуска), оставляет её там и окно не продлевает; нашедшая её в очереди на паузе тоже не продлевает, чтобы пауза не закрепляла слоты группы на всю свою длину. Запись, которую никто не продлевает, теряет место через `claimWindowMs`. Отказ promote разбирается по коду ошибки BullMQ `JobNotInState` и `getJobState`, а не по тексту сообщения. `bullmqWaker(queues)` продвигает через обёртку `Job`, построенную на очереди (конструктор в BullMQ 5.72–6.7 ничего не шлёт в Redis, это закреплено спекой), поэтому пробуждение — один скрипт без загрузки данных задачи; билет очереди, которой процесс не знает, даёт `unwoken`, и его будит процесс, который её знает, — запускайте `LineSweeper` в процессах, чей будящий знает очереди.

| Настройка | По умолчанию | Смысл |
|---|---|---|
| `line.wake(ticket, { confirmed })` | — (обязательно) | будит запаркованную запись, а с `confirmed` только проверяет, где её задача; для BullMQ — `bullmqWaker(queues)` |
| `line.promoteRetryMs` | 5 000 | неподтверждённое пробуждение повторяется через это время; первая проверка подтверждённого — через это время, дальше интервал удваивается до `claimWindowMs / 2`; заодно срок одного вызова будящего |
| `line.claimWindowMs` | 300 000 | сколько разбуженная запись держит место, пока ничто не подтверждает, что её задача в пути; каждая проверка, застающая её в ожидании, в `prioritized` или активной, окно продлевает |
| `line.wakeConcurrency` | 64 | сколько вызовов будящего (пробуждений и упреждающих проверок) у экземпляра может быть в работе одновременно — жёсткий потолок. Остальные ждут очереди (`promoteRetryMs` каждого отсчитывается с его начала), а вызов, брошенный через `promoteRetryMs`, держит своё место, пока не завершится. Пробуждение, которое ещё ждёт места, второй раз в очередь не встаёт: более новая метка той же записи заменяет его метку. Когда все места заняты брошенными вызовами, об этом говорит одно событие `wake-failed`, и ни одно пробуждение экземпляра не начнётся, пока один из них не завершится: будящий, чьи вызовы не завершаются никогда (клиент без таймаута команд на зависшем соединении), останавливает пробуждения этого экземпляра, и его запаркованные задачи вернутся по страховочной отсрочке. Дайте экземплярам `Queue`, переданным в `bullmqWaker`, соединение с `commandTimeout` (блокирующих вызовов у них нет; не делите это соединение с Worker) |
| `line.onLineEvent(group, event)` | — | `parked`, `wake` (с исходом), `wake-failed`, `park-failed`, `moved`, `expired`; исключения проглатываются |
| `safetyDelayMs` (`acquireOrPark`) | 600 000 | задержка запаркованной задачи: сама она просыпается, только если её запись потеряна (переключение мастера, истёкшая запись) |
| `maxTotalWaitMs` | не задан | как в `acquireOrDelay`; заодно ограничивает страховочную задержку, чтобы задача вернулась вовремя и провалилась с причиной; когда предел исчерпан, последний захват в очередь не встаёт |
| `LineSweeper` `{ everyMs, maxGroups, jitter, exclusive, onError }` | 5 000, 100, 0.2, `false`, — | проход (полный круг по индексу) примерно каждые `everyMs`: каждая задержка — `everyMs × (1 ± jitter)`, но не больше предела таймеров Node, первая — случайная доля `everyMs`; `exclusive` — один обходчик на префикс через аренду в Redis (см. ограничения) |
| `backoff` | по умолчанию `acquireOrDelay` | задержка, если скрипт постановки упал после `moveToDelayed` (запись от захвата всё равно её разбудит), при отказе во второй группе запуска и для задачи, которую не взяла заполненная очередь |
| `slot.maxLineLength` | `Infinity` | наибольшее число записей в очереди группы; захват, который бы его превысил, в очередь не встаёт (`full`, событие очереди `full`) |
| `priority` (`acquireOrPark`) | `job.opts.priority`, иначе 0 | приоритет записи, целое от 0 до 2²¹ (`LINE_DEFAULTS.MAX_PRIORITY`) |
| `failWhenFull` | `false` | задача, которую не взяла заполненная очередь, проваливается с `UnrecoverableError`, а не ждёт с `backoff` |

**Воркер, который умирает.** Спека падений ([`acquire-or-park.crash.redis.spec.ts`](./src/bullmq/acquire-or-park.crash.redis.spec.ts)) убивает один из трёх процессов воркера через `SIGKILL` после отказа захвата, после `moveToDelayed`, после скрипта постановки, пометившего записи (до их пробуждения), после скрипта освобождения, пометившего записи (до их пробуждения), при выборке разбуженной задачи, посреди работы и во время `worker.close()`. При страховочной задержке в минуту каждый случай завершил все 30 задач за 25 с, которые ждёт тест, и ни разу не запустил больше 3 одновременно (лимит 3): задачи вернулись через очередь, подметальщика или проверку зависших задач BullMQ. Первая версия ставила в очередь скриптом постановки, после `moveToDelayed`; воркер, умерший с задачами между этими шагами, оставлял их в `delayed` без записи, и они ждали всю страховочную задержку. Теперь в очередь ставит сам отказавший захват, а `park` подтверждает только запись своей последовательности, поэтому постановка, выполненная после того, как её задачу уже разбудили и допустили в другом месте, ничего не добавляет.

**Что нашла атака на первую версию и что это держит теперь** ([`line.healing.redis.spec.ts`](./src/group-concurrency/line.healing.redis.spec.ts), [`acquire-or-park.healing.redis.spec.ts`](./src/bullmq/acquire-or-park.healing.redis.spec.ts); каждый случай краснеет под своей мутацией):

- Разбуженная задача, простоявшая в общей очереди ожидания дольше `claimWindowMs`, возвращалась новичком, снова парковалась в хвост, а следующая разбуженная запись держала слот от всех: арендатор **останавливался**, а не замедлялся (2 из 40 задач за 15 с очереди). Теперь проверки продлевают задачу, замеченную в пути; на той же нагрузке (`bench/park-deep-wait.cjs`: 40 задач арендатора при лимите 2 за общей очередью из 200 задач, около 2,5 с в `wait`, `claimWindowMs` 1 с) за 15 с очереди выполнено 12, а все 40 — к 19,0 с, каждая задача запаркована один раз (1,95 старта на задачу), против 13 и 41,9 с (5,95 старта на задачу) у `acquireOrDelay`.
- Задачи, вернувшиеся под другой строкой держателя (деплой сменил формат) или в другой группе, оставляли старые записи, которые держали слот, пока не кончалось `claimWindowMs` (6 задач, лимит 2: 4,9 с вместо 0,15 с; с окном по умолчанию — часы). Теперь запись принадлежит задаче, и задача ждёт в одной очереди; те же 6 задач выполнены за 0,18 с, и с окном 1,5 с, и с окном 300 с.
- `withAcquiredSlot` после `held` освобождал слот другого запуска, и при лимите 1 работали две задачи. Теперь он принимает исход и после `held` только продлевает.
- Пробуждение ждалось внутри захвата, постановки и освобождения без срока: зависший будящий держал вызывающего (освобождение, на которое Redis уже ответил, не вернулось за 3 с). Теперь пробуждения идут в фоне, каждое не дольше `promoteRetryMs`.
- Помельче: перепроверка задачи в пути стоила promote и чтения состояния каждые `promoteRetryMs` (теперь чтение состояния с удваивающимся интервалом); члены индекса очередей, истёкших без присмотра, оставались до прохода подметальщика (теперь каждый скрипт очереди убирает их пачку); проход подметальщика охватывал 100 групп (теперь полный круг); задача, берущая две группы, могла держать одну, пока запаркована в другой; обычный `acquire` в группе с очередью мог забирать слот каждой передачи; упавший `moveToDelayed` оставлял запись, которая потом раньше времени продвигала повтор; истёкшие записи сверх одной пачки очистки продолжали считаться в местах (теперь за полной пачкой идут проходы по группе до конца, и истёкшую запись никогда не будят).

**Ограничения парковки** (см. также [Гарантии и ограничения](#гарантии-и-ограничения)):

- **Строгий приоритет, без старения.** Низкий приоритет получает слот, только когда не ждёт ни одна запись более высокого, поэтому постоянный поток высоких приоритетов держит его, пока поток не кончится (собственные приоритеты BullMQ ведут себя так же). Старения нет: ни один замер пока его не потребовал, а порядок со старением нельзя прочитать одним отсортированным множеством за O(log N). Слот разбуженной задачи закреплён за ней против вызывающих её или более низкого приоритета, но пришедший тем временем вызывающий более высокого приоритета его забирает, и разбуженная задача, получив отказ по прибытии, снова встаёт на своё место (ещё одна выборка). `lineSummary().oldestAgeMs` и `line(group).oldestAgeMs` — возраст САМОЙ СТАРОЙ записи, какой бы ни был её приоритет, поэтому голодающий низкий приоритет там виден.
- **FIFO внутри одного приоритета — это порядок отказов внутри одной группы** с точностью до перестановки внутри каждого набора задач, получивших право одновременно (не больше `limit`). Замер на сборке 0.13.0 (`bench/park-load.cjs`, 2026-12-13, [`bench/results/2026-12-13/sparse-order/`](./bench/results/2026-12-13/sparse-order), медианы и разброс 3 раундов; «не дальше» — наибольший сдвиг в любом раунде): 15 (11–20) из 189 запаркованных задач стартовали после задачи, получившей отказ позже них, не дальше чем на 9 мест (200 задач, лимит 10), и 83 (66–86) из 1 989, не дальше чем на 6 (2 000 задач), — тот же разброс, что у 0.12.0, замеренной вперемежку с ней (7 (4–21), не дальше 6, и 80 (69–82), не дальше 9); у `acquireOrDelay` — 159 (157–170) из 169–179 отказанных, с обгоном до 177 мест, и 1 791 (1 791–1 824) из 1 814–1 850, до 1 842 (3 раунда, `fifo-lines/delay-vs-park.jsonl`). Задачи, допущенные с первой попытки, в очередь не встают; повтор после проваленной попытки встаёт в хвост; задача, чья запись потеряла место (окно истекло без продления), встаёт в хвост.
- **Слот разбуженной задачи её ждёт.** Закрепление длится, пока задача идёт через `wait` своей очереди, за задачами всех остальных арендаторов, поэтому пропускная способность арендатора при глубокой общей очереди ограничена `limit / (время в wait + время работы)` — в `bench/park-deep-wait.cjs` (лимит 2, около 2,5 с в `wait`, 100 мс работы) за 15 с общей очереди выполнено 12 задач арендатора против 13 у `acquireOrDelay`, который держит в `wait` больше его задач сразу; после очереди парковка закончила 40 задач к 19,0 с, а цикл — к 41,9 с. Очередь не на паузе, но без работающего воркера, держит места своих разбуженных задач, пока они не выполнятся или не будут удалены. Где общая очередь ожидания глубокая, а работа короткая, `acquireOrDelay` держит в `wait` больше задач арендатора сразу.
- **Очерёдности между арендаторами нет.** Всплеск арендатора A выбирается (и паркуется) целиком раньше, чем воркеры дойдут до задач арендатора B, стоящих за ним в `wait`: в замере, где 2 000 задач арендатора A добавлены раньше 50 задач арендатора B, первая задача B стартовала через 521 мс с парковкой против 271 мс с `acquireOrDelay`. Разбуженная задача встаёт в хвост `wait`.
- **Каждый захват экземпляра стоит за очередью.** С заданным `line` методы `acquire`, `acquireDetailed`, `reserve`, `withSlot`, `acquireMany` и `acquireWaiting` считают живые записи группы и поэтому никогда не берут слот, на который имеет право запаркованная задача. Экземпляр без `line` на том же префиксе очередь не видит: задавайте `line` у каждого экземпляра, который берёт слоты в группах, где задачи паркуются.
- **Одна группа на запуск.** Запуск, взявший слот через `acquireOrPark` и получивший отказ в другой группе, отдаёт свои слоты и откладывается с отсрочкой `acquireOrDelay`, а не паркуется: парковка с удержанием могла бы заблокировать обе группы, а парковка после возврата позволяла двум задачам, берущим группы в обратном порядке, вытеснять друг друга при каждой передаче (обе просыпаются разом и обе снова берут свою первую группу). FIFO во второй группе у таких задач нет. Для нескольких групп сразу используйте `acquireMany` с `acquireOrDelay`.
- **Запаркованные задачи — это задачи `delayed` BullMQ**: `QueueInspector` считает их в `counts.delayed`, панель показывает их отложенными, и каждая выборка — старт (`attemptsStarted`): запаркованная задача стартует один раз при постановке и один раз при пробуждении, плюс по разу на каждое страховочное пробуждение. Замер: 1,95 старта на задачу арендатора A и в `bench/park-load.cjs`, и за глубокой общей очередью (`bench/park-deep-wait.cjs`; там у `acquireOrDelay` 5,95, до 9 у одной задачи). Учитывайте это в `maxStartedAttempts`.
- **Цена.** Запаркованная задача стоит около шести скриптов, сколько бы она ни ждала (отказавший захват, `moveToDelayed`, постановка, promote, подтверждение, допущенный захват), плюс чтение состояния (`getJobState`) и скрипт на каждую проверку, пока после пробуждения она стоит в `wait`, — интервал удваивается, так что проверок около log₂(время в wait / `promoteRetryMs`) плюс одна на `claimWindowMs / 2` (замер: 40 проверок на 38 разбуженных задач, ждавших около 2,5 с каждая, 64 при окне 1 с), — плюс четыре скрипта на каждое страховочное пробуждение (только если её никто не разбудил), плюс подметальщик (одно чтение индекса и один скрипт на 25 групп за проход в каждом процессе). Скрипты делают больше, чем в первой версии (карта билетов, очистка ключей префикса; с 0.13.0 очередь с приоритетами держит ещё и порядок с приоритетами): на 0.13.0 при 200 задачах парковка заняла больше процессора Redis, чем цикл (172 против 137 мс), при 2 000 — меньше (1 361 против 1 687 мс; 2026-12-13, медианы 3 раундов). Память: 536 байт на запаркованную запись сверх задачи BullMQ, как в 0.12; около 70 сверху у записи с приоритетом выше 0 (её два элемента в порядке; запись с приоритетом 0 не добавляет ничего). Индекс голов, на котором держится точный возраст старейшей головы в `lineSummary`, стоит одного `ZRANGE` и одного `ZADD` в каждом скрипте очереди: примерно на 5% больше времени Redis на скрипт (200 очередей × 20 передач, 20 200 скриптов, по 3 прогона на Redis 8.12: медиана 28,6 мкс на скрипт без него и 30,2 мкс с ним) и ещё два скрипта на каждый вызов `lineSummary`. Цифры — в [Производительности](#производительность).
- **Обход многих очередей.** Проход обходчика — полный круг по индексу очередей: одно чтение индекса на `maxGroups` групп и один скрипт на 25 групп, так что слот, освобождённый по сроку, передаётся в пределах `everyMs` плюс длительность прохода. Замер на Redis 8.12 (10 000 очередей, в каждой одна запаркованная запись и живой держатель): проход — 93 вызова и 550 скриптов, 70 мс процессора Redis и 0.29 с по часам, так что один обходчик раз в 5 с стоит около 1.4% ядра Redis. Без `exclusive` каждая реплика с обходчиком делает каждый проход (метки пробуждения не дают двум будить одну запись, так что цена — скрипты, а не двойные пробуждения): 50 реплик заняли бы около 70% ядра — там включайте `exclusive` или увеличивайте `everyMs`. Разброс не даёт репликам, запущенным вместе, обходить шаг в шаг. С `exclusive: true` обходчики префикса делят аренду (`<prefix>~lsweep`, на два периода, продлевается перед каждым вызовом прохода): обходит один, другой подхватывает в пределах двух периодов после его остановки. Один вызов, который длится дольше аренды (обход ждёт своих пробуждений), даёт другому обходчику взять аренду посреди прохода, и какое-то время обходят оба; метки пробуждения всё равно не дают разбудить запись дважды за `promoteRetryMs` (замер: два обходчика с `exclusive` раз в 50 мс, каждое пробуждение 300 мс, два обхода одновременно, ни одна запись не разбужена дважды за 1 с). Включайте её, только если будящий каждого обходящего процесса знает все очереди, чьи задачи паркуются под префиксом: будит обходом только держатель аренды.
- **`withSlot` после `acquireOrPark` — не способ работать в слоте запаркованной группы:** он отвечает `held` (слот уже взял захват) и по замыслу его не снимает. Используйте `withAcquiredSlot`. Он начинает с одного продления (ещё один скрипт на задачу), и это продление оставлено: это единственная проверка прямо перед работой, что слот ещё существует (он мог истечь или быть очищен между захватом и работой), — без неё работа началась бы в слоте, которого нет.
- **Redis Cluster:** ключи очереди (включая порядок `~lp:` и паузы `~pu`/`~ps`) лежат рядом с ключом группы (hash tag префикса); ни один скрипт не трогает одновременно группу и очередь BullMQ, поэтому очередь на другом шарде допустима (кластерная спека проверяет, что они на разных мастерах).

#### Обновление на ходу с 0.12

0.12.0 и 0.13.0 могут одновременно работать на одном Redis. Новые структуры живут в новых ключах — порядок очереди с приоритетами (`<prefix>~lp:<group>`, отсортированное множество рядом с очередью, раскладка которой с 0.12 не менялась; он существует, только пока в очереди есть запись с приоритетом выше 0) и паузы (`<prefix>~pu`, `~ps`), — и ни один прежний ключ не сменил тип, поэтому ни одна команда ни одной версии не встречает `WRONGTYPE` после выкатки. Обе версии ставят в одну и ту же очередь, будят из неё и допускают по ней. У очереди без приоритетов нет ключа порядка, и обе версии ведут её одинаково: FIFO, теми же командами. С приоритетами 0.12 передаёт слоты в порядке FIFO, 0.13 — по приоритету. Порядок 0.13 хранит только записи с приоритетами и называет каждую её последовательным номером, поэтому после изменений очереди экземпляром 0.12 ничего не перестраивается: записи, добавленной 0.12, в порядке нет, а это и значит приоритет 0; запись, которую 0.12 передал другому держателю, сохраняет номер, а с ним и приоритет (а если 0.12 её разбудил, передача слотов 0.13 считает её разбуженной); элементы записи, убранной 0.12, удаляет следующая передача слотов 0.13, которая на них наткнётся, или следующий скрипт 0.13, который найдёт их в голове порядка, — до тех пор место, которое считает 0.13, может оказаться меньше настоящего (задачу допустят на несколько мест раньше, как 0.12 и так допускает по FIFO), но не больше, и свободный слот из-за них никогда не ждёт следующего прохода: передача слотов, удалившая такие элементы, заново обходит записи с приоритетом 0. Они могут привести к тому, что запись с приоритетом разбудят раньше записи с приоритетом 0, которую они скрыли, — это порядок, а не потолок. Один скрипт удаляет до `LINE_DEFAULTS.ORDER_LEFTOVERS_PER_SCRIPT` (256) таких элементов, не тратя на них бюджет передачи слотов. Порядок живёт на час дольше ключей очереди (`LINE_DEFAULTS.ORDER_TTL_MARGIN_MS`): 0.12 продлевает очередь, но не порядок, и без этого очередь, которую поддерживают живой только экземпляры 0.12, потеряла бы приоритеты, когда порядок истёк; любой скрипт 0.13 по группе (проход `LineSweeper` на экземпляре 0.13, раз в 5 с) снова сдвигает срок порядка на час дальше срока очереди. Порядок, чьей очереди больше нет (она истекла сама или её опустошил экземпляр 0.12), удаляет следующий скрипт 0.13 по группе, а иначе он истекает через этот час (около 70 байт на запись с приоритетом). Пока не все экземпляры на 0.13: пауза действует только для экземпляров 0.13 (захват 0.12 в группе на паузе получит слот), ограничение длины проверяют только захваты 0.13, а два порядка могут разбудить разные записи на одни и те же свободные слоты — допускается та разбуженная задача, что пришла первой, другая снова встаёт на своё место, и потолок соблюдается. Ставьте группы на паузу, ограничивайте очереди и полагайтесь на приоритеты после окончания выкатки. [`rolling-update.redis.spec.ts`](./src/bullmq/rolling-update.redis.spec.ts) запускает опубликованную 0.12.0 (npm-псевдоним в devDependencies) рядом с этой версией: скрипты обеих версий на одной очереди, пауза и ограничение, которых 0.12 не видит, очередь, которую только 0.12 держит живой дольше прежнего срока порядка, очередь без приоритетов, в которую по очереди ставят и из которой передают слоты обе версии (ключа порядка нет, порядок прихода сохранён), записи, которые 0.12 добавляет в очередь с порядком (до и после её первой записи с приоритетом), и последняя запись с приоритетом, убранная 0.12 (тогда 0.13 удаляет порядок), запись с приоритетом, убранная 0.12 не из головы порядка (передача слотов 0.13 удаляет её элементы и будит следующую запись), элементы 6 или 8 убранных записей, скрывающие записи с приоритетом 0 (освобождение слота всё равно сразу будит самую старую из них), и 10 таких элементов за живой головой порядка — больше бюджета передачи слотов (запись с приоритетом 0 всё равно получает второй свободный слот), разбуженные записи с приоритетом, которые допустил 0.12, оставив элементы (следующую разбуженную запись всё равно допускают, её место не считается дальше настоящего), запись, которую 0.12 передал другому держателю и разбудил (0.13 считает её разбуженной: задач в пути никогда не больше свободных слотов), очередь с порядком, опустошённая 0.12, и Worker'ы BullMQ обеих версий, паркующие 20 задач в очередь одной группы (один раз первыми встают задачи 0.12, другой — 0.13) с передачами слотов между версиями в обе стороны, — каждая задача выполнена один раз, одновременно не больше потолка, ни одного провала.

### `WorkerShutdown` и `ShutdownDeadlineError` (`/bullmq`)

```ts
const worker = new Worker<ReportJob>(
  'reports',
  shutdown.track(async (job: Job<ReportJob>, token, signal) => {
```

```ts
process.once('SIGTERM', () => {
  void (async () => {
    // Stay below the orchestrator's grace period (e.g. 30 s in Kubernetes).
    const report = await shutdown.close({ deadlineMs: 25_000 });
```

`track(processor)` оборачивает процессор (учёт идущих задач и `signal`, который прерывает дедлайн выключения, объединённый с сигналом самого BullMQ); `attach(worker)` привязывает Worker; `inFlight()` — id идущих задач; `close({ deadlineMs, abortGraceMs = 1000, handBackDelayMs = 1000 })` → `{ drained, interrupted, handedBack, handBackFailed, durationMs }`:

1. `pause(true)` — перестать брать задачи, не дожидаясь идущих (иначе за время дренажа Worker набрал бы новых);
2. ждать начатые задачи до `deadlineMs` (учёт обёрткой, а не событиями: задача, отложенная `DelayedError`, не шлёт ни `completed`, ни `failed`);
3. по дедлайну прервать их сигналы `ShutdownDeadlineError`, дать им `abortGraceMs`, затем `close(true)`; иначе обычный `close()`;
4. отчёт. Прерванные задачи выполнятся снова на другом воркере (восстановление зависших) — поэтому их id и возвращаются.

Сигнал самого BullMQ (отмена задачи) переносится в сигнал обёртки событием, а не через `AbortSignal.any`: в BullMQ 5.72 он не нативный `AbortSignal`, и `AbortSignal.any` ронял каждую задачу (найдено прогоном `test:oldest`). Задача, которую Worker взял уже после начала выключения (пауза BullMQ не отменяет начатую блокирующую выборку), не выполняется: она отдаётся обратно через `moveToDelayed(now + handBackDelayMs)` — не «на сейчас», иначе этот же Worker брал бы её по кругу — и называется в `handedBack`. Если отдать её нельзя (`moveToDelayed` отклонился, у вызова нет токена или у задачи нет `moveToDelayed`), она не проваливается — это потратило бы попытку задачи, которую никто не выполнял, — и называется в `handBackFailed` с причиной и `ran`. Пока ожидание ещё идёт, она выполняется, как остальные, под дедлайном (`ran: true`). Когда ожидание закончилось (дождались или дедлайн прошёл), времени на неё уже нет: она не выполняется (`ran: false`), BullMQ получает `DelayedError` и оставляет её активной без траты попытки, её блокировка больше не продлевается, и проверка зависших вернёт её в очередь через `lockDuration` — та же судьба, что у прерванной задачи. До проверки 0.12.0 такая задача после ожидания выполнялась вовсе без дедлайна и держала обычный `close()` всё своё время (2 088 мс при `deadlineMs` 100 и `abortGraceMs` 100), дольше grace-периода. Отклонённая отдача, чья команда всё же дошла до Redis (потерянный ответ), оставляет задачу там отложенной, и она выполнится ещё раз позже. Держите `deadlineMs` ниже grace-периода пода с запасом на `close`: после него придёт SIGKILL. Все три длительности — числа в `[0, 2³¹ − 1]` (большие значения и `NaN` Node молча превращает в 1 мс); иначе `close` отклоняется до первого шага, и отказ не запоминается, так что повтор с верными настройками выключает. То же для `close` до `attach` (SIGTERM во время старта) и для отказа до вызова `worker.close` (отклонилась пауза): приём задач возобновляется, а второй `close` начинает заново. После этого повторный `close` возвращает тот же отчёт, как и после отказа самого `worker.close`.

### Очередь мёртвых (`/bullmq`)

```ts
// Jobs that failed for good are copied with reason, stack trace and data.
const detach = attachDeadLetter(worker, dead, { onError: (error) => console.warn(String(error)) });
```

```ts
export async function replayDeadLetters(): Promise<void> {
  for (const entry of await dead.getJobs(['wait'])) {
    await retryDeadLetter(entry, queue); // 'retried' (same job), 'readded' (same id) or 'already-retried'
  }
}
```

`attachDeadLetter(worker, deadQueue, { onError? })` возвращает функцию отключения. Задача копируется, только когда провалилась **окончательно** (попытки кончились или `UnrecoverableError`) — по состоянию задачи, а не по событию, которое BullMQ шлёт на каждую проваленную попытку. Задача в `failed` — окончательный провал; так же и задача, которой уже нет (`unknown`), если у объекта задачи в Worker стоит `finishedOn`: так оставляет `removeOnFail: true` или `{ count: 0 }`, потому что BullMQ удаляет задачу раньше, чем шлёт `failed` (до 0.12.0 такие задачи не копировались никогда). Попытка, которую повторят, лежит в `waiting`, `delayed` или `prioritized` без `finishedOn` и пропускается. Задача, превысившая `maxStalledCount`, тоже копируется: проверка зависших сама её не проваливает, а возвращает в ожидание с отложенным провалом, и Worker, который выберет её следующим, проваливает её, не выполняя (`UnrecoverableError: job stalled more than allowable limit`, обычное событие `failed` с задачей; замерено на BullMQ 5.72, 5.81, 6.0 и 6.7 и закреплено тестом на каждой). Копию делает только Worker с подключённой очередью мёртвых, поэтому подключайте её к каждому Worker очереди. Без копии проваленная задача удаляется политикой хранения вместе с причиной. У копии (`DeadLetterEntry`: `queue`, `jobId`, `name`, `data`, `opts`, `failedReason`, `stacktrace`, `attemptsMade`, `failedAt`) детерминированный id (очередь, id задачи, момент провала), так что повтор события дубликата не создаёт. Ошибки записи уходят в `onError` (иначе игнорируются: исключение в обработчике события Worker уронило бы процесс).

`retryDeadLetter(entry, targetQueue)`: если исходная задача ещё в `failed` — её `retry()` (`'retried'`); если политика хранения её уже удалила — добавляется заново с тем же id и только безопасными настройками (`DEAD_LETTER.RETRY_OPTS`: `attempts`, `backoff`, `priority`, `removeOnComplete`, `removeOnFail`, `lifo`; без `repeat`, `delay`, `parent`) (`'readded'`); если она есть в другом состоянии — отказ (повтор задвоил бы её). Затем запись очереди мёртвых удаляется. Несовпадение имени очереди — отказ.

Повтор на той же записи безопасен. До постановки в очередь вызов пишет в запись `replay.startedAt`, после — `replay.requeued` (через `updateData` записи). Вызов на уже поставленной записи (её удаление не удалось или упал обработчик, который её выполнял) только удаляет её и отвечает `'already-retried'`; так же и начатый повтор, чья исходная задача уже не в том провале (в очереди, выполняется, выполнена или снова провалилась позже и получила свою запись). Один случай различить нельзя: начатый повтор без `requeued`, чьей исходной задачи уже нет. Либо постановки не было (процесс умер до неё, а исходную задачу удалила политика хранения), либо она была, а запись `requeued` потерялась (таймаут), и задача потом выполнилась и удалилась своей политикой хранения. Добавить её заново во втором случае значит выполнить задачу второй раз (замер: `removeOnComplete`, запись один раз упала по таймауту, следующий вызов добавил задачу заново, и она выполнилась дважды), поэтому вызов отказывает с ошибкой, где названы задача и `startedAt`, а запись остаётся. Проверив, что задача не выполнялась (её логи, её последствия), вызовите ещё раз с `{ assumeNotRequeued: true }`, чтобы добавить её заново. Объект записи без `updateData` (не задача BullMQ) ничего не записывает, и второй вызов на нём, как раньше, отказывает. Внутри обработчика Worker на очереди мёртвых запись активна и заблокирована, и BullMQ отказывается её удалять; поэтому запись с `token` не удаляется (`removeEntry` там по умолчанию `false`), её завершает возврат из обработчика. `{ removeEntry }` меняет умолчание.

### Переход с самописных реализаций

- **Дефекты, которые пакет закрывает.** `heartbeat` истёкшего слота занимал его заново мимо потолка (`ZADD` без `XX` воскрешал слот); «уже держит» проверяется раньше потолка (иначе повтор держателя при полном потолке получал отказ); предпроверка без продления занятого слота — `reserve`.
- **Чего в пакете нет.** Режима без срока держателя (срок несёт весь ключ группы, и активность его продлевает) — для задач, которые штатно ждут дольше любого порога; второго ключа с индексом адресов и отдачи слота через cooldown; штрафов и cooldown по IP и хосту — это другой механизм.
- **Берите новый префикс ключей.** Команды ZSET по старому строковому ключу счётчика отвечают `WRONGTYPE` на каждый вызов сразу после выкатки, а очки прежних ZSET — часы реплики или время захвата, а не дедлайн по `TIME` сервера. Старые ключи просто истекут.
- **Проверяйте на настоящем Redis, а не на `ioredis-mock`:** его Lua считает в 32-битных целых, `TIME × 1000` переполняется в отрицательное «сейчас», и сроки слотов там не работают вовсе.

### `OrphanedJobsCleanup` (`/orphan-cleanup`)

Хэш задачи, на который не ссылается ни один индекс статуса (рассинхрон при обрыве соединения посреди перехода), — сирота. BullMQ его никогда не удаляет.

```ts
const cleanup = new OrphanedJobsCleanup(redis, {
  queuePrefixes: ['bull:emails', 'bull:reports'],
  // Without a logger a refused queue (unknown BullMQ version, nested queue) is one process warning.
  logger: console,
  // Replicas running the same schedule do the work once.
  runLockKey: 'myapp:orphan-cleanup-lock',
  // First run on an unfamiliar installation: report only, delete nothing.
  dryRun: true,
});
```

**Отказанная очередь не молчит:** очередь незнакомой версии BullMQ, с нечитаемой `meta` или с вложенной очередью не убирается (`scanned=0` для неё), называется в `report.unsupportedQueues` и предупреждением в журнале. Без `logger` вместо этого — предупреждение процесса (`process.emitWarning`, код `BULLMQ_KIT_UNSUPPORTED_VERSION`, Node печатает его в stderr), по одному на очередь и причину в процессе: до 0.12.0 обычное обновление минорной версии BullMQ выключало уборку без единого слова. `QueueInspector` с `orphans` отдаёт сирот такой очереди как `null` с `orphansNote`, а не `0`. Пустой список очередей отвергается в конструкторе: `:*` от пустого префикса прошёлся бы по всему Redis. Для первого запуска на незнакомой инсталляции берите `dryRun: true`: `orphanKeys` (что удалилось бы) и `keptKeys` (что осталось и почему) по категориям, ничего не удаляя.

**Проверка версии.** Уборка удаляет ключи и знает раскладку ключей BullMQ, поэтому перед каждой очередью читает `<queue>:meta`, поле `version` (`bullmq:X.Y.Z`, его пишет каждый `new Queue`). Очередь вне проверенных диапазонов — или без этого поля — **не убирается** и называется в `report.unsupportedQueues` с причиной и в журнале: «не смогли определить» не значит «знакомая раскладка». Проверенные диапазоны (`BULLMQ_SUPPORTED_VERSIONS.RANGES`, по одному на проверенный мажор): **5.72.0 … 5.81.x** и **6.0.0 … 6.7.x** (`MIN` — нижняя граница, `MAX_MINOR` — последний проверенный минор; патчи внутри него принимаются). Все четыре границы проверены, а не заявлены: `pnpm test` гоняет весь набор против каждой из них (псевдонимы в devDependencies). Младше 5.72.0 нет `keepLastIfActive` (ключ `dn:`), и на 5.71.1 набор красный. Верхняя граница — минор, а не мажор: служебные ключи BullMQ вводит в минорах (`dn:` — в 5.72, `repeat:` job schedulers — в 5.16, relay — в 6.x). Тест держит каждую границу равной версии псевдонима, против которого идёт набор, так что подъём devDependency без подъёма границы — красный. Мажор вне списка (7, 4) — отказ. Предрелиз младше своего релиза и отвергается (`5.72.0-beta.1`, `6.0.0-beta.1`). `unsupportedBullmqVersion(raw)` возвращает причину отказа или `null`.

**BullMQ 6 против 5** — сверено по исходникам (Lua и `QueueKeys` установленных 5.81, 6.0 и 6.7) и прогоном набора: имена и типы ключей очереди те же, хэш задачи, `de:`/`dn:` и хвосты пишутся теми же полями. Отличия, которые уборка учитывает:

- пауза больше не переносит `wait` в список `paused`: задачи приостановленной очереди остаются в `wait`. Список `paused` — наследство очередей, поставленных на паузу при BullMQ 5 (BullMQ 6 возвращает его в `wait` при `resume`); уборка по-прежнему проверяет его — задачи в нём живы;
- relay BullMQ 6 держит ключи в `<prefix>::relay:{<ns>}:…` — с ПУСТЫМ сегментом после префикса, вне пространства очередей `<prefix>:<name>:…`. Но если префикс relay совпал с префиксом очереди (`bull:orders`), его ключи лежат ВНУТРИ её пространства, и хэши узлов и удержанных сообщений (без `timestamp`) с `deleteUntimestamped` удалялись бы по второму наблюдению (проба на 6.7.7). Поэтому ключ с пустым сегментом сразу после префикса очереди (`<queue>::…`) кандидатом не становится никогда.

Словарь ключей сверяется с `QueueKeys.getKeys()` установленной BullMQ в каждом прогоне (на нём построен и собственный `Queue.removeOrphanedJobs` BullMQ), а индексы статусов — с ключами настоящей очереди, где лежат id задач во всех состояниях: новый индекс в BullMQ — красный тест, а не удалённые живые задачи.

| | Этот пакет | Почему |
|---|---|---|
| `waiting-children` среди индексов | учитывается | без него хэш родителя flow, ждущего детей, удаляется как сирота |
| id задачи с `:` | допустим; служебные хвосты распознаются шаблоном | пропуск любого суффикса с `:` прятал бы сирот с такими id |
| TTL на живые хэши | **нет** | при неограниченном ожидании в очереди TTL теряет тело задачи |
| несколько очередей с общим бюджетом | да | один прогон не растёт с числом очередей |
| подтверждение перед удалением | проверка и удаление одним скриптом Lua на хэш | задача не может попасть в индекс между проверкой и удалением |
| очередь, чей префикс вложен в убираемую | **отказ всей очереди** плюс проверка в скрипте для каждого кандидата | префикс BullMQ может содержать `:`: очередь `x` с префиксом `bull:jobs` живёт в ключах `bull:jobs:x:*`, и её живые задачи по индексам `bull:jobs` неотличимы от сирот |
| хэш без `timestamp` | **не удаляется** (настройка `deleteUntimestamped`) | так же выглядит служебный хэш версии BullMQ, которой уборка не знает |
| ключ `<queue>::…` (пустой сегмент после префикса) | **не кандидат** | так BullMQ 6 отделяет relay; при префиксе relay, равном префиксу очереди, его хэши лежат в пространстве очереди. Задача с id, начинающимся с `:`, лишь не убирается |

Про TTL: если ожидание в очереди не ограничено, TTL на хэш теряет тело задачи на проде. Если проект ограничивает ожидание по замыслу, TTL (например, 24 ч) безопасен — тогда это отдельный механизм проекта. Пакет TTL не ставит: безопасный срок — знание проекта, а не уборки.

**Один скрипт на кандидата.** Кандидат (его нет в снимке индексов) проверяется и удаляется одним скриптом Lua, а скрипты батча идут одним пайплайном, так что задача не может попасть в индекс между проверкой и удалением. Скрипт оставляет хэш, если: это не хэш (`TYPE` внутри скрипта); префикс до любого `:` в id задачи сам является очередью BullMQ — хэш `P:meta` с `version` или `opts.maxLenEvents` либо строка `P:id` (`kept.nested`; полный обход, увидевший `P:meta`/`P:id`, отказывает всей очереди до удаления); у задачи есть живой `:lock` (`kept.locked`); id есть в любом индексе статуса — `prioritized`, `delayed`, `completed`, `failed`, `waiting-children` (`ZSCORE`), `stalled` (`SISMEMBER`), затем `wait`, `active`, `paused` (`LPOS`; списки идут последними, потому что `LPOS` отсутствующего id проходит весь список — 15 мс на миллион элементов на Redis 7.4; индекс неожиданного типа → `kept.unverifiable`); он моложе `graceMs` по своему `timestamp` против часов Redis (`timestamp` из будущего — тоже молодой; нечисловой — возраст неизвестен, и хэш остаётся); в нём нет `name` и `opts`, которые `storeJob.lua` пишет тем же `HMSET` (`kept.notJob`); у него нет `timestamp` и есть поле, которое BullMQ никогда не пишет в хэш задачи (`kept.notJob`: чужой хэш в пространстве ключей очереди; `BULLMQ_KEYS.JOB_HASH_FIELDS` перечисляет все поля, которые пишет BullMQ 5.72–6.7, и тест прогоняет настоящую BullMQ по жизненному циклу задачи, закрепляя список для каждой проверяемой версии); у него нет `timestamp` (`kept.untimestamped`, если не задан `deleteUntimestamped`, — тогда по второму наблюдению и не раньше `graceMs`; до 0.12.0 под это подходил любой хэш без `timestamp`, включая чужой `{owner, counter}`); на него указывает ждущая дедуплицированная задача (`dn:`). Иначе он удаляет хэш и те же хвосты, что удаляет BullMQ (`:logs`, `:dependencies`, `:processed`, `:failed`, `:unsuccessful`, как в `removeJobKeys.lua`), и указывающий на него ключ дедупликации `de:` вместе с `dn:` — иначе id дедупликации остался бы занятым навсегда, и каждая новая задача молча «дедуплицировалась» бы в несуществующую. Отложенная задача в `dn:` ждала завершения сироты, которого не будет никогда, так что её данные и так застряли; BullMQ отбрасывает её так же при удалении задачи, а отчёт её считает (`droppedDeduplicationNext`, ключи — в `droppedDeduplicationNextKeys`, строка `warn`; в dryRun — что было бы отброшено). Заново как новая задача она не добавляется. Это шло бы дальше самой BullMQ, чей `removeJob` удаляет `dn:` вместе с задачей, которой тот ждал (закреплено тестом на каждой проверяемой BullMQ), а создание задачи из `dn:` — внутренний код BullMQ (`moveToFinished.lua`: новый id или сохранённый `jid`, заново поставленный ключ `de:`, родитель в потоке и его зависимости, список, в который задача попадает), и между 5.72 и 5.81 он разный. Поэтому решает оператор: сначала прогон с `dryRun: true`, затем прочитать каждый хэш из `droppedDeduplicationNextKeys` (`HGETALL`: `name`, `data` в JSON, `opts` в том виде, как их хранит BullMQ, `jid`, если у задачи был свой id, `pk`/`pd`/`pdk`, если она была дочерней в потоке), добавить ещё нужные задачи через продюсер (с его собственными настройками, а не сохранёнными), и после этого прогон без `dryRun`. `:lock` не удаляется никогда: лок значит, что воркер, возможно, ещё держит задачу; он истечёт сам.

Ключи, известные заранее, идут в `KEYS`; `de:`/`dn:` скрипт собирает из префикса очереди (id дедупликации известен только внутри), как и сам BullMQ. В Redis Cluster BullMQ работает только с хэш-тегом в префиксе, так что эти ключи в том же слоте. Проба на Redis 7.4 в режиме кластера: скрипт читает и удаляет необъявленный ключ того же слота (и с shebang `#!lua`, и без него); отказ — только для ключа другого слота или другого узла. Dragonfly необъявленные ключи по умолчанию отвергает, но BullMQ там и сам требует `--default_lua_flags=allow-undeclared-keys`.

**Flow.** BullMQ 5.81 не создаёт ключей `:children` и `:parent`: связь — поля `parentKey`/`parent` в хэше ребёнка и хвосты родителя `:dependencies`, `:processed`, `:failed`, `:unsuccessful`. Каждый хэш дерева лежит в индексе статуса (родитель — в `waiting-children`, дети — в своих). Тест на настоящем дереве (внук и ребёнок выполнены, второй ребёнок отложен) проверяет, что среди всех ключей очереди фильтр делает кандидатами ровно четыре хэша дерева.

| Настройка | По умолчанию (`CLEANUP_DEFAULTS`) | Смысл |
|---|---|---|
| `queuePrefixes` | — (обязательна, непустая) | `bull:<name>` на каждую очередь. Пустой список отвергается: `:*` от пустого префикса прошёлся бы по всему Redis |
| `dryRun` | `false` | ничего не удалять; `orphanKeys` перечисляет, что удалилось бы, и доля сирот считается по нему |
| `deleteUntimestamped` | `false` | удалять хэши без `timestamp` по второму наблюдению, не раньше `graceMs`. В чистой BullMQ поздние записи сначала проверяют `EXISTS`, такие сироты почти не возникают, а риск удалить служебный хэш высок |
| `graceMs` | 60 000 | хэш моложе не удаляется никогда |
| `maxJobsPerRun` | 5 000 | хэшей задач, проверяемых за прогон |
| `maxScannedKeysPerRun` | 200 000 | ключей, возвращённых SCAN за прогон, вместе с хвостами (хвостов бывает во много раз больше задач) |
| `maxRunMs` | 60 000 | потолок длительности прогона (проверяется между батчами): SCAN с MATCH по десяткам миллионов ключей обходит их все при малом числе совпадений |
| `maxSnapshotZsetSize` | 100 000 | sorted set больше в снимок не читается (`completed` без `removeOnComplete` держит миллионы id); кандидаты сначала сверяются с ними по `CLEANUP_DEFAULTS.ZSET_PREFILTER_BATCH` (500) id на скрипт, и живые остаются (`kept.alive`), не попадая в батчи удаления, которые `maxListWorkPerBatch` режет под обход списков, им не нужный (до 0.12.0 3 000 живых задач `completed` рядом с длинным `wait` стоили 3 000 пайплайнов, по сетевому кругу каждый). Списки читаются в снимок всегда: проверка списка — `LPOS`, O(N) на id |
| `maxSnapshotListSize` | 1 000 000 | список статуса длиннее — очередь в этом прогоне пропускается (`unsnapshottedIndexes`): снимок держит id в памяти процесса, и 10 млн id в `wait` — это сотни МБ. `Infinity` снимает потолок (клиенту тогда не нужен `llen`) |
| `maxListScan` | 1 000 000 (с 0.9.0; прежде `Infinity`) | `LPOS … MAXLEN` на кандидата; более длинный список без id в своём начале → `kept.unverifiable`, и сироты такой очереди ждут, пока список не сократится. Умолчание — из замера в разделе [Производительность](#производительность). `Infinity` — без потолка; `0` отвергается (Redis понимает `MAXLEN 0` как «весь список») |
| `maxListWorkPerBatch` | 1 000 000 | уменьшать батчи удаления так, чтобы «кандидатов × длина списков» оставалось ниже этого: Redis исполняет пайплайн подряд, и 100 сирот при `wait` на миллион держали бы его 1.5 с |
| `scanCount`, `batchSize`, `snapshotPage` | 500, 100, 10 000 | `COUNT` у SCAN, кандидатов на пайплайн, страница снимка; `0` отвергается |
| `highOrphanShare` | 0.1 | доля сирот, при которой выставляется `report.highOrphanShare` |
| `reportKeysLimit` | 100 | ключей, возвращаемых в `orphanKeys` и по каждой причине в `keptKeys` |
| `logger` | — | `{ log, warn, debug? }` (подходят `console` и `Logger` Nest): строка на сироту (debug), итог (log), усечение, непроверенные и крупные индексы (warn) |
| `scanClients` | основной клиент | Redis Cluster: SCAN обходит один узел — передайте мастера, списком или функцией (`() => cluster.nodes('master')` зовётся каждый прогон, так что failover учитывается). Курсор хранится на узел (`host:port` клиента ioredis, иначе его место в списке); проверка и удаление идут через основной клиент. Пустой список отвергается |
| `runLockKey` | — | лок прогона `SET NX PX` на `maxRunMs` + 30 с; занят → `lockedOut: true`; снимается только свой лок. С локом состояние обхода (курсоры SCAN по узлу и очереди, пройденные узлы, кандидаты, перенесённые через потолок времени, очередь, с которой продолжать, наблюдения хэшей без `timestamp` по часам сервера Redis) хранится в Redis в `<runLockKey>:state` (`{<runLockKey>}:state` для ключа без хэш-тега, чтобы оба были в одном слоте), пишется, только пока прогон держит свой лок, и живёт `CLEANUP_DEFAULTS.RUN_STATE_TTL_MS` (7 дней). Какая бы реплика ни выиграла следующий прогон, или перезапущенный процесс, обход продолжается: до 0.12.0 состояние жило в памяти процесса, и при перезапуске или другой реплике каждый прогон начинался с курсора 0 и не уходил дальше первых `maxJobsPerRun` хэшей. Хранится не больше `MAX_SHARED_PENDING` (10 000) перенесённых кандидатов и `MAX_SHARED_UNTIMESTAMPED` (10 000) наблюдений; остальные найдёт следующий цикл. Уборки разных очередей могут делить один `runLockKey`: каждая сохраняет состояние других, её собственные очереди идут первыми в потолке перенесённых кандидатов, а полный обход забывает только наблюдения своих очередей (до проверки 0.12.0 уборка на каждом полном обходе забывала наблюдения соседней, и с `deleteUntimestamped` та никогда не доходила до второго наблюдения). Состояние очереди, которую больше никто не обходит, остаётся до истечения ключа. Уборка реже раза в неделю каждый раз начинает обход заново. Держите ключ вне пространств ключей очередей |
| `cluster` | по клиенту (`isCluster`) | Redis Cluster: каждому префиксу очереди нужен хэш-тег, иначе отказ в конструкторе |
| `now` | `performance.now()` (монотонные) | часы длительностей (потолок прогона, отсрочка хэшей без `timestamp`), для тестов. До 0.12.0 это был `Date.now`, так что шаг часов вперёд удалял хэши без `timestamp` раньше срока, а шаг назад держал прогон дольше его лока |

`run()` → `CleanupReport`: `scanned`, `scannedKeys`, `deleted`, `durationMs`, `orphans`, `orphanKeys`, `highOrphanShare`, `dryRun`, `kept` (`alive`, `locked`, `young`, `unknownAge`, `notHash`, `unverifiable`, `untimestamped`, `notJob`, `nested`, `errors` — ошибка команды в ответе пайплайна считается как `errors`, а не как удалённое), `keptKeys`, `truncatedBy` (`CLEANUP_STOP_REASON`: `jobs` | `keys` | `time` | `null`), `unsnapshottedIndexes`, `unsupportedQueues`, `lockedOut`, `droppedDeduplicationNext`, `droppedDeduplicationNextKeys`. Одновременные вызовы `run()` одного экземпляра делят один прогон; между репликами — `runLockKey`. Скрипты идут по SHA (`EVALSHA`; скрипт проверки — около 2.5 КБ текста), при `NOSCRIPT` (рестарт Redis, `SCRIPT FLUSH`, failover) — повтор через `EVAL`; клиент без `evalsha` использует `EVAL`. Место остановки на потолке — курсор SCAN плюс число уже просмотренных ключей этого батча, так что батч с хэшами больше `maxJobsPerRun` не начинается каждый прогон с начала. Между батчами SCAN, страницами снимка и батчами удаления процесс уступает цикл событий через `setImmediate` (а не `await Promise.resolve()`, который не пропускает ни таймеры, ни ввод-вывод). `ORPHAN_VERDICT` называет ответы скрипта по кандидату; `BULLMQ_KEYS` — словарь ключей. `OrphanedJobsCleanup.isJobKeySuffix(suffix)` говорит, является ли суффикс ключа после префикса очереди хэшем задачи (а не служебным ключом, хвостом задачи или вложенным пространством).

**Не поддерживается:** группы BullMQ Pro (по описанию Pro их задачи лежат в ключах групп, а не в `wait`; уборка этих индексов не знает и сочла бы задачи сиротами — на Pro не проверялось, к очередям Pro не подключать); клиент с `keyPrefix` у ioredis (отвергается в конструкторе; BullMQ его тоже не поддерживает).

### `QueueInspector` и `toPrometheus` (`/inspect`)

```ts
const inspector = new QueueInspector(new Redis(), { queuePrefixes: ['bull:emails', 'bull:reports'] });

createServer((_request, response) => {
  inspector.inspect().then(
    (health) => {
      response.setHeader('content-type', 'text/plain; version=0.0.4');
      response.end(toPrometheus(health));
    },
```

`new QueueInspector(redis, { queuePrefixes, maxActiveScan = 1000, maxWaitScan = 100, concurrency = 4, orphansConcurrency = 1, orphans = false, cluster? })`; `inspect()` → `QueueHealth[]` в порядке `queuePrefixes`, один скрипт Lua на очередь (согласованно, по часам сервера, только чтение), по `concurrency` очередей и по `orphansConcurrency` подсчётов сирот одновременно (до 0.12.0 — строго по одной: 40 очередей с сиротами занимали 0,4 с на локальном Redis и растут с сетевой задержкой); первая упавшая очередь отклоняет вызов. `inspectSettled()` → `QueueInspection[]`, по одному на очередь в том же порядке: `{ prefix, status: 'fulfilled', health }` или `{ prefix, status: 'rejected', error }` для очереди, чей снимок не удался, а остальные очереди всё равно отчитываются; неудачный подсчёт сирот оставляет здоровье очереди с `orphans: null` и причиной в `orphansNote`. `inspect()` ведёт себя по-прежнему. В Redis Cluster каждому префиксу нужен хэш-тег (отказ в конструкторе; до 0.12.0 первый `inspect()` падал с `CROSSSLOT`):

| Поле | Смысл |
|---|---|
| `known` | у очереди есть хоть один ключ в этом Redis (`meta`, `id` или индекс); `false` — опечатка в префиксе или очередь в другом хранилище (бэкенд PostgreSQL в BullMQ 6): её нулевые счётчики значат «здесь ничего», и `toPrometheus` не выводит для неё счётчики задач |
| `counts` | размер каждого индекса из `INSPECT_STATUSES` (`wait`, `active`, `paused`, `delayed`, `prioritized`, `waiting-children`, `completed`, `failed`) |
| `paused` | `meta.paused` (BullMQ 5 и 6) |
| `unexpectedTypes` | ключи статусов не того типа — не читаются; их счёт `0` значит «не прочитано», а снимки остальных очередей не падают |
| `stuckActive` | `{ count, scanned, sample }`: `maxActiveScan` **самых старых** активных задач (с хвоста списка: воркер ставит новую задачу в голову) без `:lock` — лок истёк, то есть воркер умер или не продлевает |
| `oldestWaitAgeMs` | возраст самой старой ждущей задачи по `wait`, `paused` и `prioritized`; `null` — таких нет. Worker берёт с хвоста `wait`, задача `lifo` кладётся в этот же хвост, поэтому читаются голова и последние `maxWaitScan` задач каждого списка и первая задача до `maxWaitScan` уровней приоритета (`priority · 2³² + counter`). Точно, если за самой старой обычной задачей ждут не больше `maxWaitScan` задач lifo и уровней приоритета не больше; до 0.12.0 одна свежая задача lifo прятала очередь часовой давности, а задачи с приоритетом не смотрелись вовсе |
| `delayedOverdueMs` | насколько опоздала самая ранняя отложенная задача (растёт — некому переводить отложенные в wait); `null` — таких нет |
| `failedIncrease` | провалы с прошлого снимка этого экземпляра, никогда не отрицательно; `null` на первом. Если `failedTotal` есть в обоих снимках — прирост этого счётчика (точно, что бы ни удалило хранение); иначе прирост `failed`, обрезанный снизу нулём, — он не видит провалов, удалённых `removeOnFail` в промежутке (до 0.12.0 удаление или повтор проваленных задач делали его отрицательным) |
| `failedNetChange` | `counts.failed` минус значение прошлого снимка, со знаком |
| `failedTotal` | собственный счётчик провалов BullMQ (`<prefix>:metrics:failed`, поле `count`), только растёт; есть, когда Worker собирают метрики (опция Worker `metrics`), иначе `null` |
| `orphans` | число сирот через уборку в dryRun с `orphans: true` (или настройками уборки); это SCAN всего пространства очереди — включайте редко; иначе `null`, и `null`, когда посчитать не удалось (неподдерживаемая версия BullMQ, нечитаемая `meta`, вложенная очередь, занятый лок, список статуса выше потолка снимка) |
| `orphansNote` | почему `orphans` — `null`, хотя подсчёт включён, или `partial: …`, когда пробный прогон остановился на потолке (продолжит с того же места при следующей инспекции); `null` — полный подсчёт или подсчёт выключен |

`lineToPrometheus(summary, metricPrefix = 'bullmq_kit_line', labels = {})` выводит итоги `slots.lineSummary()` (парковка): `_groups`, `_sampled_groups`, `_parked`, `_in_transit`, `_oldest_age_seconds`, `_longest`, без меток по группам. Когда групп больше `maxGroups`, итоги описывают только прочитанные группы, а выборка между вызовами сдвигается по кругу; для точных итогов задайте `maxGroups` больше числа групп. `_oldest_age_seconds` точный по всем группам в каждом опросе (индекс голов), так что правилу по нему окно не нужно: до проверки 0.12.0 это была старейшая голова выборки, и застрявшая очередь появлялась только в пределах `groups / maxGroups` опросов. Для инспектора запаркованные задачи — задачи `delayed`: растущий `counts.delayed` при включённой парковке — это очередь, а не застрявший планировщик.

`toPrometheus(health, metricPrefix = 'bullmq_queue')` выводит gauge `_known`, `_jobs{queue,state}` (только для известных очередей), `_paused`, `_unexpected_type_keys`, `_stuck_active`, `_oldest_wait_age_seconds`, `_delayed_overdue_seconds`, `_orphans`, `_orphans_measured` (при подсчёте сирот: 1 — посчитано, 0 — не удалось; алертите по нему: алерт только по `_orphans` читает пропавший ряд как «сирот нет») и счётчик `_failed_total` (алертите по его `rate()`, а не по gauge `failed`, каждое падение которого `rate()` прочёл бы как сброс счётчика). Неизвестные значения не выводятся, а не пишутся как `0`: «ноль» и «не мерили» — разные ответы. Метки экранируются; кроме `state` единственная метка — префикс очереди. На BullMQ 6 приостановленная очередь держит задачи в `wait` (`counts.wait` растёт, `counts.paused` — ноль, и `oldestWaitAgeMs` растёт, как у очереди без воркеров), поэтому исключайте `bullmq_queue_paused == 1` из алертов на возраст ждущих; на BullMQ 5 то же правило работает без изменений.

## Производительность

### `GroupConcurrency`

Замер `bench/capacity.cjs` 2026-12-07 (`pnpm build && REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/capacity.cjs ../dist`): Apple M4 (10 ядер, 16 ГБ), macOS 27.0.1, Docker Desktop 4.99.0 (Docker Engine 29.9.3) (linux/arm64), Redis 8.12.0 в docker, Node.js 24.22.1 на хосте, ioredis 6.1.1, bullmq-kit 0.11.0. Все вызывающие работают в одном процессе Node.js через не больше чем 8 соединений, поэтому числа описывают эту установку, а не потолок Redis. Каждая строка измерена 5 раз (по 8 000 операций, при 128 вызывающих — 8 064); в ячейке медиана, а в скобках — разброс по 5 прогонам. Пара — `acquire` + `release`. Тот же прогон — в [`repro/README.md`](./repro/README.md#benchmark-the-cost-of-a-slot).

**Базовые линии через те же соединения:** сколько стоит сама установка, чтобы отличить цену слота от цены сетевого обмена. Пара `INCR` + `DECR` — два обмена, как `acquire` + `release`.

| вызывающих | `PING` | пара `INCR` + `DECR` | `acquire` + `release`, новая группа на каждую пару |
|---|---|---|---|
| 1 | 6 309/с (6 086–6 444), p99 0.49 мс | 3 167/с (2 887–3 251), p99 0.94 мс | 2 932/с (2 754–2 972), p99 1.00 мс |
| 8 | 25 746/с (23 502–26 687), p99 0.74 мс | 12 415/с (11 564–12 679), p99 1.47 мс | 10 714/с (10 589–11 423), p99 1.71 мс |
| 32 | 73 665/с (63 725–86 883), p99 1.06 мс | 42 194/с (35 359–43 170), p99 1.80 мс | 31 011/с (26 327–32 304), p99 2.33 мс |
| 128 | 206 240/с (187 624–230 105), p99 2.52 мс | 102 268/с (99 661–105 737), p99 3.18 мс | 59 837/с (57 554–60 931), p99 4.26 мс |

- **Один вызывающий упирается в сетевой обмен:** пара слота (2 932/с) стоит примерно столько же, сколько пара `INCR` + `DECR` (3 167/с) через то же соединение. При 128 вызывающих цена скриптов видна: 59 837 пар слота/с против 102 268 пар счётчика/с, p99 4.26 мс против 3.18 мс.
- **Новая группа на каждую пару:** захват создаёт ключ группы, снятие его удаляет, поэтому ключей групп одновременно не больше, чем вызывающих; отказов нет. Сколько групп существует в Redis, на цену вызова не влияет (вызов трогает один ключ).
- **Одна горячая группа, потолок 10:** 2 926/с при 1 вызывающем, 10 548/с при 8. При 32 и 128 вызывающих большинство вызовов — отказы у потолка (4 756 из 8 000 и 7 193 из 8 064), а отказ — один скрипт, поэтому эти строки (42 605/с и 87 984/с) — в основном цена отказа, а не пары.
- **`EVALSHA` вместо `EVAL`:** с 0.11.0 скрипты уходят по SHA (текст скрипта захвата — около 2 КБ, SHA — 40 байт). Тот же замер со сборкой 0.10.2, запущенный между двумя прогонами 0.11.0: новая группа на каждую пару, 128 вызывающих — 37 053/с (31 493–38 289), p99 7.00 мс, против 59 837/с и 56 014/с у 0.11.0; при 1 и 8 вызывающих разница в пределах разброса. По счётчикам сервера прогон отправил 581 535 скриптов как `EVALSHA` и 2 как `EVAL` (первый вызов каждого скрипта после `FLUSHALL`). Ответ `NOSCRIPT` (перезапуск, `SCRIPT FLUSH`, переключение) повторяется один раз через `EVAL`; он распознаётся по тексту ошибки, а не через `instanceof Error`, поэтому клиент из другого realm (Jest `globalSetup`, контекст `vm`) или обёртка, отклоняющая простым объектом `{ message }`, тоже откатываются на `EVAL`.
- **Разброс:** второй прогон 0.11.0 дал 2 745, 10 800, 27 231 и 56 014 пар/с для 1–128 вызывающих — внутри разброса выше или рядом с ним. Прежняя версия этой таблицы была одним прогоном на строку, и повторы отличались от неё на 10–68%.
- **Число держателей группы почти не влияет на цену:** один вызов против группы из 0, 1 000 и 100 000 держателей с потолком выше числа держателей (проверка `ZCARD` выполняется и пускает) — p50 0.16 мс, p99 0.63 / 0.47 / 0.50 мс; отказ у полной группы (потолок равен числу держателей, заодно считается подсказка для повтора) — p50 0.15–0.16 мс, p99 0.51 / 0.57 / 0.54 мс; в slowlog ничего (тот же прогон; ZSET: снятие просроченных и `ZCARD` логарифмичны, подсказка читает один элемент по рангу). Исключение — момент, когда разом истекают все держатели большой группы: их снимает следующий вызов, разово O(N), и этот замер его не меряет.
- **Память:** 116 байт на группу с одним держателем и сроком жизни ключа (100 тыс. групп — 11 МБ; тот же прогон; от 111 до 116 байт в пяти прогонах того вечера, включая 0.10.2), при ключах длиной около 19 байт (`bench:project-12345`) и идентификаторах держателей около 12 (`holder-12345`); более длинные префиксы, имена групп и держателей добавляют свою длину. Группы с ключом из внешнего ввода живут не дольше самого позднего держателя, поэтому память ограничена темпом новых групп × `ttlMs`, а не их общим числом.
- **Потолок — один поток Redis:** все решения — скрипты на одном узле. В Redis Cluster префиксу обязателен хэш-тег — конструктор отказывает префиксу без него для всех методов, а не только для `acquireMany`, ожидания и очереди парковки, чьи скрипты объявляют ключи нескольких групп или общие ключи префикса, — так что ВСЕ группы префикса живут на одном шарде, и кластер потолок одного префикса не поднимает; поднимают его несколько префиксов (несколько `GroupConcurrency` с разными тегами) на разных шардах. Режима с тегом на группу нет: вызовам одной группы он бы подошёл, `acquireMany` и очереди — нет.
- Каждая работа в `withSlot` добавляет продление раз в `ttlMs / 3`: 10 тыс. одновременных работ при `ttlMs` 30 с — ещё 1 тыс. скриптов/с.

**Повтор у потолка: подсказка против экспоненты и ожидания.** Одна горячая группа, потолок 10, работа 20 мс, `ttlMs` 30 с, 200 работ — ровно тот случай, когда подсказка `retryAfterMs` (худший случай) почти равна аренде слота.

| путь | всё за | ожидание слота p50 / max | скриптов Redis |
|---|---|---|---|
| `acquireOrDelay` 0.5.1 (задержка = подсказка), BullMQ 6.7.7, Worker concurrency 50 | 120.8 с (90.8–120.9) | 60.4 с / 120.6 с | 613 захватов + 2 809 BullMQ (413 отсрочек) |
| `acquireOrDelay` 0.11.0 (экспонента от 100 мс), BullMQ 6.7.7, Worker concurrency 50 | 2.26 с (1.24–2.27) | 0.58 с / 2.11 с | 762 захвата + 1 530 BullMQ (360 отсрочек) |
| `withSlot(..., { timeoutMs })` 0.11.0 внутри того же обработчика BullMQ — ожидание освобождения | 0.62 с (0.62–0.63) | 0.25 с / 0.48 с | 700 пакета + 460 BullMQ |
| `withSlot`, повтор опросом min(50 мс, подсказка), без BullMQ (подсказка p50 29 999 мс) | 1.04 с (1.03–1.05) | 0.54 с / 1.02 с | 2 510 (1 900 отказов `limit`) |
| `withSlot(..., { timeoutMs })` 0.11.0, 200 вызовов в одном процессе, без BullMQ | 0.47 с (0.46–0.47) | 0.24 с / 0.45 с | 800 |

Замер: `bench/acquire-or-delay-load.cjs` (`delay` или `wait`) и `bench/slot-wait-load.cjs` (`poll` или `wait`): `pnpm build && scripts/with-redis.sh node bench/<script> ../dist 200 10 20 30000 <режим>`. Строка 0.5.1: 2026-12-08, сборка коммита 0.5.1 с тем же BullMQ 6.7.7, на той же машине и со свежим Redis 8.12.0 на каждый прогон, 5 прогонов вперемешку с 5 прогонами текущей сборки, которая в тот день заняла 1.54 с (1.44–1.55); 0.5.1 движется целыми подсказками по 30 с (четыре прогона по 120.8–120.9 с, один 90.8 с), а 2026-11-15 она заняла 90.9 с в одном прогоне на другой машине с BullMQ 5.81 и Redis 7.4. Остальные строки: 2026-12-07, машина и версии из таблицы выше, свежий Redis 8.12.0 на каждый прогон, 5 прогонов; каждое число — медиана 5 прогонов, в скобках разброс общего времени. Скрипты пакета посчитаны на его собственном клиенте, остальные скрипты сервера — BullMQ. Идеал — 400 мс (200 / 10 × 20). Ожидание внутри обработчика держит слот параллельности Worker'а и лок задачи, пока задача ждёт: здесь все задачи из одной группы, поэтому за этими слотами Worker'а никто больше не стоял. Первая версия ожидания будила на каждом снятии ПЕРВОГО ожидающего, и несколько снятий разом будили одного и того же: 3.3 с при перепроверке раз в секунду. Теперь занявший будит следующих ожидающих по числу оставшихся свободных слотов.

**Парковка против цикла** (`bench/park-load.cjs`, 2026-12-08, машина выше, свежий Redis 8.12.0 на каждый прогон, BullMQ 6.7.7, один Worker с concurrency 50, 20 мс работы, `ttlMs` 30 с, лимит 10 на арендатора; 3 раунда, режимы вперемешку, медиана и разброс; сырые результаты — [`bench/results/2026-12-08/`](./bench/results/2026-12-08)). Процессор Redis — `used_cpu` главного потока за прогон. «Не по порядку» — задачи арендатора A, стартовавшие после задачи, получившей отказ позже них, и наибольший обгон в местах.

| нагрузка | режим | всего | выборок на задачу | скрипты (пакет + BullMQ) | процессор Redis, мс | не по порядку (из отказанных), макс. мест | тенант B: первый старт / конец, мс |
|---|---|---|---|---|---|---|---|
| 200 задач | `acquireOrDelay` | 1,24 с (0,92–1,24) | 2,45 | 692 + 1 405 | 85 (76–93) | 179 (189), 188 | — |
| 200 задач | `acquireOrPark` | 0,61 с (0,57–0,63) | 1,95 | 1 014 + 1 131 | 121 (99–130) | 2 (190), 4 | — |
| 200 задач | ожидание `withSlot` | 0,54 с (0,53–0,63) | 1,00 | 687 + 476 | 48 (46–85) | — | — |
| 2 000 A + 50 B | `acquireOrDelay` | 30,84 с (30,30–31,26) | 5,37 | 13 069 + 28 869 | 1 597 (1 528–1 615) | 1 885 (1 909), 1 912 | 271 / 636 |
| 2 000 A + 50 B | `acquireOrPark` | 5,54 с (5,49–5,63) | 1,99 | 10 239 + 11 245 | 1 119 (1 075–1 156) | 39 (1 989), 9 | 521 / 647 |

- Парковка выбирает отложенную задачу примерно дважды (отказ и передача слота), сколько бы та ни ждала; у цикла выборок тем больше, чем дольше ожидание (2,5 на задачу при 200, 5,4 при 2 000).
- При 200 задачах парковка тратит больше скриптов пакета (захват, постановка, подтверждение каждого пробуждения, передача) и больше процессора Redis, чем цикл; при 2 000 — около половины скриптов и 70% процессора Redis от цикла. Первая версия парковки занимала 66 и 737 мс: разницу стоят карта билетов, очистка ключей префикса и скрипт подтверждения.
- Ожидание внутри обработчика при 200 задачах одного арендатора по-прежнему быстрее всех, но держит слот Worker'а и лок задачи всё время ожидания.
- Первая задача арендатора B с парковкой стартует позже: всплеск арендатора A выбирается и паркуется раньше, чем воркеры дойдут до B. Очерёдности между арендаторами нет.
- Передача слота, от пробуждения до допуска разбуженной задачи (в одном процессе): p50 3 мс, p99 до 40 мс (пробуждения теперь идут в фоне, рядом с работой самого вызывающего). Valkey 8.1.12, один раунд: 200 задач: 0,57 с с парковкой против 1,30 с с циклом; 2 000 задач: 5,67 с с парковкой против 30,20 с с циклом. Память: 536 байт на запаркованную запись (идентификаторы держателей по 38 байт, билеты по 61: билет хранится трижды — в записи, в обратной карте и в карте билетов префикса с её сроком; `bench/park-load.cjs ../dist memory 100000`).
- Повторный прогон на итоговой сборке 0.12.0 (после независимой проверки: жёсткий потолок `wakeConcurrency` и индекс голов), та же машина позже в тот же день, 3 раунда: 200 задач — 0,70 с с парковкой против 1,44 с с циклом и 0,59 с с ожиданием; 2 000 A + 50 B — 5,59 с против 30,05 с, 1,99 против 5,23 выборки на задачу, 1 045 против 1 514 мс процессора Redis; 536 байт на запаркованную запись. При 200 задачах все режимы были на 10–25% медленнее, включая два, которых изменения не касаются, так что дело в машине, а не в изменении; таблица и сырые строки — в [`bench/results/2026-12-08/`](./bench/results/2026-12-08).

**Цена паузы, ограничения длины и приоритетов (0.13.0)** (2026-12-13, та же машина, свежий Redis 8.12.0 на каждый прогон; опубликованная 0.12.0 и 0.13.0 вперемежку, 5 раундов `bench/park-load.cjs park` и 7 раундов `bench/line-cost.cjs` — скриптов очереди без BullMQ; сырые результаты в [`bench/results/2026-12-13/fifo-lines/`](./bench/results/2026-12-13/fifo-lines)). Нагрузка прежняя — без приоритетов, пауз и ограничений, — так что это цена для всех, кто обновится:

| мера | 0.12.0 | 0.13.0 |
|---|---|---|
| парковка, 200 задач: всего / CPU Redis | 0,77 с (0,68–0,78) / 149 мс (130–181) | 0,76 с (0,72–0,83) / 171 мс (155–196) |
| парковка, 2 000 A + 50 B: всего / CPU Redis | 5,80 с (5,77–5,97) / 1 218 мс (1 134–1 275) | 5,76 с (5,68–6,10) / 1 193 мс (1 143–1 238) |
| команд выполнил сервер, 2 000 A + 50 B (включая команды внутри скриптов) | 531 147 | 531 348 |
| скриптов (пакет + BullMQ), стартов на задачу | 10 239 + 11 523, 1,99 | 10 235 + 11 449, 1,99 |
| только скрипты очереди, 10 400 скриптов: CPU Redis / команд | 473 мс (419–532) / 294 853 | 489 мс (454–502) / 294 753 |
| память на запаркованную запись | 536 байт | 536 байт (и около 70 сверху у записи с приоритетом выше 0) |
| `acquire` + `release`, новая группа на пару, 1 / 128 вызывающих | 2 908 / 58 597 пар/с | 2 864 / 59 384 пар/с |
| один вызов при 0, 1 000, 100 000 держателей, p50 | 0,16 мс | 0,16 мс |

- Очередь, у всех записей которой приоритет 0, выполняет команды 0.12.0, скрипт за скриптом (проверяется через MONITOR в `line.fifo-cost.redis.spec.ts`): у неё нет порядка с приоритетами, а единственный `EXISTS`, который каждый скрипт очереди выполнял и в 0.12.0, теперь заодно говорит, есть ли у очереди порядок и есть ли у префикса запись о паузах, так что ни то ни другое не стоит команды; пауза читается (один `ZSCORE`, не больше раза за скрипт), только пока такая запись есть — группа префикса на паузе или пауза с концом уже кончилась, а `pausedGroups`, `lineSummary`, `sweepLines`, `resume` или `pause` её ещё не убрали, — и только там, где она что-то решает. Остаётся постоянная добавка, около 0,5 мкс на скрипт очереди (`EXISTS` называет семь ключей, у состояния группы больше полей, общий Lua определяет на несколько функций больше): 21,5 против 20,6 мкс внутри скриптов на скрипт очереди, на одном сервере, 10 раундов — меньше разброса любой нагрузки выше.
- Захват (`acquire`, `reserve`, `acquireMany`, захват с ожиданием) читает паузу своей группы одним `ZSCORE`: в пределах разброса замера (`acquire` + `release` замерены на первой сборке 0.13.0, захваты в ней те же).
- С приоритетами очередь держит рядом порядок, в котором только записи с приоритетом (по два элемента, около 70 байт), поэтому ни один скрипт не делает работы, пропорциональной длине очереди, когда приходит первая запись с приоритетом или уходит последняя: в очереди из 50 000 записей включение порядка — 49 команд и 0,25 мс Redis, а сборка, упорядочивавшая всю очередь при первой записи с приоритетом (`2cb3ea4`), тратила 156 команд и 124 мс и повторяла это при каждом включении (`bench/order-flip.cjs`; [`bench/results/2026-12-13/sparse-order/`](./bench/results/2026-12-13/sparse-order)). Запись с приоритетом 0 за записями с приоритетами находится поиском (логарифмическим по расстоянию), без чтения всего их ряда. С приоритетом у каждой задачи тенанта A — 665 850 команд и 1 343 мс (1 262–1 393) CPU Redis при 2 000 A + 50 B против 530 821 и 1 116 мс без приоритетов; с приоритетом у каждой десятой — 781 997 команд и 1 328 мс: каждая передача слотов ищет мимо записей с приоритетами, которые копятся в голове очереди за записями с приоритетом 0 (на 19% больше команд, чем у `2cb3ea4`, где в порядке была каждая запись; CPU Redis в пределах разброса). Первая сборка 0.13.0 держала порядок из всех записей рядом с КАЖДОЙ очередью и почти столько же стоила без приоритетов: 679 200 команд и 1 376 мс (1 353–1 489) в том же замере, на 28% больше команд и на 12–29% больше CPU Redis в двух её прежних замерах ([`bench/results/2026-12-13/`](./bench/results/2026-12-13)).
- Порядок внутри одного приоритета остаётся перестановкой внутри каждого набора задач, получивших право одновременно (не больше `limit`): не по порядку 15 (11–20) из 189, не дальше 9 мест, против 7 (4–21), не дальше 6, при 200 задачах, и 83 (66–86) из 1 989, не дальше 6, против 80 (69–82), не дальше 9, при 2 000 (3 раунда, `sparse-order/park-load.jsonl`; наибольший сдвиг в любом раунде).
- Очередь, которую во время обновления на ходу изменил экземпляр 0.12, не перестраивается: запись, добавленная 0.12, имеет приоритет 0 потому, что её нет в порядке, переданная другому держателю запись сохраняет номер, а с ним и свои элементы, а элементы записи, убранной 0.12, 0.13 удаляет, когда на них наткнётся.

**Разбуженная задача за глубокой общей очередью** (`bench/park-deep-wait.cjs`, та же машина и день, 3 раунда, медианы и разброс): арендатор A — 40 задач при лимите 2 и 100 мс работы; у арендатора B 15 с держится 200 ждущих задач, так что каждая задача A, вернувшаяся в `wait`, стоит за ними около 2,5 с (один Worker, concurrency 8); `promoteRetryMs` 250, подметальщик раз в 250 мс.

| режим | A выполнено за время очереди | все 40 выполнены к | стартов на задачу A (макс.) | проверок разбуженных |
|---|---|---|---|---|
| `acquireOrDelay` | 13 (10–13) | 41,9 с (40,3–42,6) | 5,95 (9) | — |
| `acquireOrPark`, `claimWindowMs` 1 с | 12 (12–12) | 19,0 с (19,0–19,1) | 1,95 (2) | 64 (64–66) на 38 разбуженных |
| `acquireOrPark`, окно по умолчанию (300 с) | 12 (12–12) | 19,0 с (18,9–19,1) | 1,95 (2) | 40 на 38 разбуженных |

Первая версия парковки за ту же очередь с окном 1 с выполнила 2 задачи A и запарковала их 70 раз: разбуженные записи истекали в `wait`. Слот, отданный разбуженной задаче, ждёт её через `wait`, поэтому во время очереди парковка цикл не обгоняет; она не останавливается и не выбирает задачи заново.

### Уборка сирот

Замер `bench/orphan-cleanup.cjs` (`pnpm build && scripts/with-redis.sh node bench/orphan-cleanup.cjs`): Redis 7.4 в docker на ноутбуке; очередь из 100 тыс. хэшей задач (90 тыс. в `completed`, 10 тыс. сирот) рядом с 1 млн чужих ключей; задержку Redis меряет PING с другого соединения во время прогона.

| сценарий | прогон | хэшей/с | PING соседа p50 / p99 / max |
|---|---|---|---|
| списки статусов пусты | 1.3 с | 78 тыс. | 0.36 / 3.3 / 5.4 мс |
| `wait` на 100 тыс. | 12.1 с | 8.2 тыс. | 9.9 / 15 / 41 мс |

- Чужие ключи почти бесплатны: SCAN с MATCH прошёл 1.1 млн ключей, прогон занял 1.3 с.
- **Цена — сироты × длина списков статусов.** Проверка сироты в скрипте делает `LPOS` по `wait`, `active`, `paused`, и отсутствующий id проходит список целиком: около 1 мс на сироту на 100 тыс. элементов (здесь 10 тыс. сирот × 100 тыс. = +10.8 с). Всё это время Redis занят скриптами, и соседние команды ждут: p50 PING вырос в 27 раз.
- Когда это опасно: очередь с длинным `wait` (отставание обработки) и массовый рассинхрон одновременно — то есть ровно во время инцидента. Ограничивает это `maxListScan` (сироты при длинном списке остаются до его сокращения, `kept.unverifiable`) или меньший `maxJobsPerRun` (цена делится на прогоны).

**Потолок `maxListScan` — замер для умолчания** (`node bench/orphan-cleanup.cjs list-scan` и `list-scan-beyond` под `scripts/with-redis.sh`, Redis 7.4 в docker на ноутбуке, 2026-11-21). 20 тыс. хэшей, из них 2 тыс. сирот; ни одной сироты нет в `wait`, поэтому каждый `LPOS` идёт до потолка — худший случай. PING с соседнего соединения каждые 2 мс; по три повтора на точку, столбец p99 — разброс повторов.

| длина `wait` | `maxListScan` | прогон | удалено / не проверено | PING p50 | PING p99 |
|---|---|---|---|---|---|
| 10 тыс. | `Infinity` | 0.3 с | 2000 / 0 | 0.9–1.4 мс | 8.8–12.2 мс |
| 10 тыс. | 1 млн | 0.3 с | 2000 / 0 | 0.9–1.2 мс | 8.0–8.8 мс |
| 100 тыс. | `Infinity` | 2.4 с | 2000 / 0 | 8.5–9.3 мс | 11.3–13.3 мс |
| 100 тыс. | 1 млн | 2.3 с | 2000 / 0 | 8.7–8.9 мс | 10.4–11.4 мс |
| 100 тыс. | 10 тыс. | 0.3 с | 0 / 2000 | 1.8–1.9 мс | 3.6–4.6 мс |
| 1 млн | `Infinity` | 22 с | 2000 / 0 | 8.2–8.3 мс | 9.8–12.1 мс |
| 1 млн | 1 млн | 22 с | 2000 / 0 | 8.3–8.6 мс | 12.4–14.0 мс |
| 1 млн | 100 тыс. | 2.9 с | 0 / 2000 | 1.1 мс | 5.0–5.3 мс |
| 1 млн | 10 тыс. | 0.8 с | 0 / 2000 | 1.8–2.0 мс | 5.5–8.5 мс |
| 3 млн, `maxSnapshotListSize: Infinity` | `Infinity` | 11 с (300 сирот) | 300 / 0 | 27.6 мс | 31.2 мс (max 51 мс) |
| 3 млн, `maxSnapshotListSize: Infinity` | 1 млн | 4.9 с | 0 / 300 | 7.7 мс | 9.5 мс (max 16 мс) |

- До миллиона p99 соседа от потолка не зависит: пайплайн удаления и так ограничен `maxListWorkPerBatch` (около 15 мс работы на пайплайн), и между пайплайнами Redis отвечает другим. Цена длинного `wait` — длительность прогона и p50 (Redis занят почти весь прогон), а не p99.
- Ничем не делится только ОДИН скрипт: `LPOS` по списку длиннее миллиона идёт целиком одной командой. Это видно лишь со снятым потолком снимка (`maxSnapshotListSize` по умолчанию тоже миллион): на 3 млн без потолка p99 соседа 31 мс, max 51 мс.
- Отсюда умолчание 1 млн: в пределах снимка по умолчанию поведение то же, что без потолка (все сироты удаляются), а снятый потолок снимка больше не открывает неограниченный скрипт. Потолок 100 тыс. снижал p99 при `wait` в миллион примерно с 12 до 5 мс, но оставлял неубранными ВСЕ сироты любой очереди с отставанием больше 100 тыс.; если p99 вам важнее уборки во время отставания, задайте его явно.
- **Почему не «искать только у концов списка».** Новые задачи входят в `wait` с головы (`LPUSH`) или с хвоста (`RPUSH` при `lifo`), и окно у концов выглядит достаточным. Но снимок длинного списка читается страницами, неатомарно: `LREM` посреди списка во время чтения (удаление задачи, `promote`, `changePriority`) сдвигает элементы из непрочитанной части в прочитанную. Задача, давно лежащая в середине, не попадает в снимок, её `timestamp` старый, грейс её не защищает, и находит её только полный `LPOS` в скрипте удаления. Поэтому полный `LPOS` — рубеж, а не неэффективность; цену ограничивают `maxListScan` и `maxJobsPerRun`.

## Гарантии и ограничения

- **Атомарность:** каждое решение `GroupConcurrency`, `GroupRateLimit`, `FairShare` и каждая проверка-с-удалением уборки — один скрипт Lua; время — `TIME` первичного узла Redis, а не часы воркера (это настенное время хоста Redis: шаг часов там или переключение на реплику с другими часами сдвигает все сроки).
- **Идемпотентное снятие:** `release` — это `ZREM`; повтор ничего не меняет. Упавший держатель освобождает слот через `ttlMs`.
- **Рекомендательный потолок на одном первичном узле:** Redis реплицирует асинхронно, поэтому при переключении последние захваты и снятия могут потеряться, и потолок может быть превышен, пока эти задачи не закончатся. [`WAIT`](https://redis.io/docs/latest/commands/wait/) после захвата сужает это окно ценой задержки, но не закрывает его. Работу, пережившую свой слот, ничто не ограждает: держатель узнаёт о потере из `heartbeat` или сигнала `withSlot`, а остальные его записи Redis не отвергает.
- **Ограниченное пространство ключей:** ключи групп истекают вместе с самым поздним держателем; вёдра темпа — при наполнении; очереди ожидающих — вместе с регистрациями. Память ограничена темпом новых групп × `ttlMs`, а не их общим числом (≈ 116 байт на группу с одним держателем; Redis 8.12.0, 2026-12-07).
- **Потолок пропускной способности:** один поток Redis. Замер 2026-12-07 (Apple M4, Redis 8.12.0 в docker, все вызывающие в одном процессе Node.js, медиана 5 прогонов): 2.9 тыс. пар acquire+release/с для одного вызывающего — это предел сетевого обмена (пара `INCR` + `DECR` через то же соединение: 3.2 тыс./с) — и 60 тыс./с для 128 (p99 4.3 мс; `INCR` + `DECR`: 102 тыс./с); число держателей в группе почти не влияет на цену. Хэш-тег кладёт все группы одного префикса на один шард кластера — для масштабирования берите несколько префиксов.
- **`retryAfterMs` — худший случай**, а не расписание: с продлением это почти всегда полный `ttlMs`. Ждать по нему — терять пропускную способность на порядки (замер: 200 работ, потолок 10, работа 20 мс, `ttlMs` 30 с — 121 с с подсказкой в роли задержки (0.5.1) и от 1.5 до 2.3 с с экспоненциальной задержкой (0.11.0), оба через один и тот же Worker BullMQ 6.7.7 на одной машине; 0.62 с с ожиданием внутри обработчика того же Worker'а, 0.47 с — 200 вызовов `withSlot` в одном процессе без BullMQ).
- **Цена уборки сирот** — сироты × длина списков статусов (`LPOS` проходит список целиком для отсутствующего id): около 1 мс на сироту на 100 тыс. элементов списка, и всё это время Redis медленнее отвечает другим. Ограничивают её `maxListScan`, `maxListWorkPerBatch` и `maxJobsPerRun`; числа — в разделе [Производительность](#производительность) и в [`bench/`](./bench).
- **Копия в очередь мёртвых — по возможности:** её делает событие в процессе воркера; процесс, умерший между провалом и копией, её не сделает, а Worker без подключённой очереди мёртвых не делает её вовсе (задачу, превысившую `maxStalledCount`, проваливает тот Worker, который выберет её следующим, — любой Worker очереди). Это помощник разбора, а не гарантия доставки.
- **Пауза группы** останавливает её слоты, а не выборку BullMQ: задачи группы на паузе всё равно выбираются один раз, а потом паркуются (`acquireOrPark`) или откладываются (`acquireOrDelay`). Идущие держатели сохраняют слоты. Паузу видят только экземпляры 0.13 и новее.
- **Задача у потолка сначала выбирается:** с `acquireOrDelay` воркер переносит её в `delayed`; каждая отсрочка — новый старт (`attemptsStarted`) и стоит около одного скрипта захвата и трёх скриптов BullMQ; задержка растёт по отсрочкам самой задачи, поэтому порядка прихода внутри группы нет ([`acquireOrDelay`](#acquireordelay-bullmq)). С `acquireOrPark` она встаёт в очередь своей группы (по приоритету, FIFO внутри приоритета) и выбирается снова, только когда освобождение передаёт ей слот (около шести скриптов на запаркованную задачу плюс чтение состояния и скрипт на каждую проверку, пока разбуженная задача стоит в `wait`, с удваивающимся интервалом); порядок — по приоритету, а внутри приоритета это порядок отказов внутри одной группы, очерёдности между группами нет, а разбуженная задача встаёт в хвост `wait`, пока её слот её ждёт, поэтому глубокая общая очередь ожидания ограничивает пропускную способность арендатора ([Парковка](#парковка-acquireorpark-bullmq)).
- **Чего нет:** обёртки над всем API BullMQ, планировщика повторяющихся задач (в BullMQ есть job schedulers), держателей слота без срока, вытеснения в `FairShare`, а также ожидания слота, очереди и парковки с `FairShare` (`acquireOrPark` принимает `GroupConcurrency`). Не планируются, потому что пакет — набор для эксплуатации BullMQ с открытым кодом, а не клон BullMQ Pro: выборка из групп по кругу, пакеты и продолжение повторённой задачи с последнего выданного значения (observables BullMQ Pro) — это Pro делает внутри очереди.
- **Тексты:** сообщения ошибок, строки журнала и тексты `HELP` в Prometheus — на английском. Программные поля (`outcome`, `reason`, поля отчётов, классы ошибок) стабильны; разбирать тексты сообщений не нужно.

## Поведение при отказах

Пакет отказывает закрыто — «не смогли определить» никогда не значит «можно»:

- ошибка Redis — исключение, а не `false`: «не смогли спросить» и «нельзя» — разные ответы, и политику выбирает вызывающий;
- неверные аргументы (пустая группа или держатель, `ttlMs ≤ 0` или больше `2³¹ − 1`, дробный или отрицательный `limit`, `cost` больше ёмкости, отсутствие хэш-тега в режиме кластера, пустой `queuePrefixes`, нулевые размеры батчей) отвергаются **до** любого обращения к Redis или в конструкторе;
- уборка сирот при сомнении не удаляет: незнакомая или отсутствующая версия BullMQ, вложенная очередь, индекс неожиданного типа, слишком длинный для проверки список, нечисловой или отсутствующий `timestamp`, хэш без `name`/`opts` — хэш остаётся и учитывается в `kept` или `unsupportedQueues`. Без `logger` отказанная очередь — ещё и одно предупреждение процесса (`BULLMQ_KIT_UNSUPPORTED_VERSION`);
- `withSlot` считает неподтверждённое продление потерей слота через `ttlMs − ttlMs/10`, прерывает работу и отклоняется, даже если работа вернула значение;
- замёрзшая сеть: проверяйте её с клиентом, у которого есть `commandTimeout`; клиент BullMQ (`maxRetriesPerRequest: null`) ждёт вечно по замыслу.

## Совместимость

| | Поддерживается и проверено |
|---|---|
| Node.js | ≥ 24 |
| Redis | 7.4 и 8; Redis Cluster 7.4 (три мастера) |
| Valkey | 8.1.12 (`valkey/valkey:8-alpine`, 2026-12-08): весь набор с BullMQ 6.7.7 + ioredis 6.1.1, BullMQ 5.81.5 + ioredis 6.1.1 и BullMQ 5.72.0 + ioredis 5.11.1 (по 343 теста в 0.11.2; 0.12.0 прошла свои 481 с BullMQ 6.7.7 + ioredis 6.1.1), кластер Valkey из трёх мастеров (8 тестов) и воспроизведения (`repro/run.sh`: у AFTER пик 3 в каждом раунде); `pnpm test` повторяет первый прогон и кластер |
| `ioredis` | 5 (5.11.1) и 6 (6.1.1) |
| `bullmq` | 5 и 6 (peer `^5 \|\| ^6`); уборка сирот — только 5.72.0–5.81.x и 6.0.0–6.7.x |
| BullMQ 6 на PostgreSQL | помощники `/bullmq`, на BullMQ 6.0.0 и 6.7.7 с PostgreSQL 17 (`pnpm run test:postgres`); потолки остаются в Redis; `/inspect` и `/orphan-cleanup` такие очереди не видят (см. [Требования](#требования)) |
| TypeScript (потребитель) | 5.9, 6.0, 7 — CJS и ESM, проверено на собранном пакете |
| обновление на ходу с 0.12 | 0.12.0 и 0.13.0 на одном Redis и одном префиксе: ни один ключ не сменил тип; паузы, ограничения длины и приоритеты действуют только для экземпляров 0.13 ([подробно](#обновление-на-ходу-с-012)); `rolling-update.redis.spec.ts` запускает опубликованную 0.12.0 в каждом прогоне версий |

Не проверяйте на `ioredis-mock`: его Lua считает в 32-битных целых, `TIME × 1000` переполняется, и сроки слотов там не работают вовсе. Dragonfly по умолчанию отвергает необъявленные ключи (BullMQ там и сам требует `--default_lua_flags=allow-undeclared-keys`).

**Не проверялось:** Dragonfly, BullMQ Pro. Valkey ради совместимости с клиентами отвечает `redis_version:7.2.4`; его собственная версия — `valkey_version`.

## Проверка и разработка

```sh
pnpm install
pnpm run typecheck   # src and examples/
pnpm run lint        # biome
pnpm test            # eight runs, see below; needs docker
pnpm run test:consumers  # the packed tarball in throwaway projects; needs network access to the npm registry
pnpm run build
```

`pnpm test` гоняет набор восемь раз через `jest-groups` (группы не больше 300 тестов, не больше 2 воркеров, одна группа за другой), каждый раз против одноразового Redis в docker, и падает, если хоть один тест пропущен (набор без Redis не зелёный, а красный):

| Скрипт | BullMQ | ioredis | Redis |
|---|---|---|---|
| `test:latest` | последняя 6 (devDependency) | 6 | 8 |
| `test:bullmq5` | последняя 5 (`bullmq-5`) | 6 | 7.4 |
| `test:bullmq6-oldest` | 6.0.0 (`bullmq-6-oldest`) | 5 (`ioredis-5`) | 8 |
| `test:oldest` | 5.72.0 (`bullmq-oldest`) | 5 (`ioredis-5`) | 7.4 |
| `test:cluster` | последняя 6 | 6 | Redis Cluster 7.4, три мастера (docker или локальные процессы `redis-server`) |
| `test:valkey` | последняя 6 | 6 | Valkey 8 (`valkey/valkey:8-alpine`) |
| `test:valkey-cluster` | последняя 6 | 6 | кластер Valkey 8, три мастера (всегда docker) |
| `test:postgres` | последняя 6, затем 6.0.0, очереди в PostgreSQL 17 (`postgres:17-alpine`) | 6, затем 5 | 8 (потолки) |

Перед тестами каждый прогон печатает, какой сервер ему достался, по `INFO server` (`[redis-test] server: valkey 8.1.12 (reports redis_version 7.2.4); image: valkey/valkey:8-alpine`), а прогоны Valkey отказываются от любого другого сервера (`REDIS_TEST_EXPECT_SERVER=valkey`), так что адрес, уже заданный в оболочке, не превратит их в прогон на Redis.

Подмена — `moduleNameMapper` jest (`BULLMQ_UNDER_TEST`, `IOREDIS_UNDER_TEST`): действует на весь граф модулей, включая ioredis внутри BullMQ 6 (там он peer). Готовый Redis вместо docker — `REDIS_TEST_URL` / `REDIS_CLUSTER_TEST_NODES`.

`pnpm run test:consumers` — матрица потребителей (`scripts/consumer-matrix.sh`): собранный пакет ставится `npm install` БЕЗ `--legacy-peer-deps` (слишком узкий peer дал бы `ERESOLVE` каждому потребителю) в проекты с ioredis 5/6, BullMQ 5/6 и без BullMQ, TypeScript 5.9, 6.0 и 7, CJS и ESM; в каждом tsc проверяет код, передающий НАСТОЯЩИЕ `Redis`/`Cluster`/`Worker`/`Queue`/`Job` в API пакета, и грузится каждый вход. Те же пары клиентов компилирует `src/consumer-types.spec.ts` внутри набора.

- Всё, что зависит от Redis, идёт против настоящего Redis и настоящей BullMQ: атомарность, сроки слотов, время сервера; раскладку ключей пишет сама BullMQ.
- Отказы внедряются по-настоящему: замерзающий TCP-прокси (`src/testing/freezing-tcp-proxy.ts`: сокет открыт, байты не идут) в обоих режимах клиента ioredis, неудачные продления, `SCRIPT FLUSH` (`NOSCRIPT`), подменённые ответы скриптов, ошибки пайплайна.
- Утверждения о времени — порядком событий и значениями от Redis, а не часами теста (гейт `specsDoNotTimeWithWallClock`): «A заметил потерю» раньше «B занял слот»; ожидающий получил слот при перепроверке раз в минуту — значит, разбудила публикация.
- Каждая правка 0.6.0 проверена мутацией по числу упавших тестов: снятая правка обязана делать тест красным. Так найдены и закрыты слабые тесты: вложенная очередь без `meta` (признак `id`), удаление хэшей без `timestamp` «по умолчанию» (тест передавал настройку явно), пауза Worker при одном слоте, гонка блокирующей выборки BullMQ после паузы. 0.13.0 проверена так же: каждое новое поведение сначала красное на 0.12.0, затем 24 мутации правки, все красные (список — в CHANGELOG); одна (просмотр вперёд в порядке очереди по последовательности) сначала была зелёной, и её спеку переписали.
- Словарь ключей сверяется с `QueueKeys.getKeys()` установленной BullMQ в каждом прогоне и с ключами настоящей очереди, где лежат id задач во всех состояниях.

Бенчмарки — в [`bench/`](./bench) (`pnpm build && scripts/with-redis.sh node bench/<script>.cjs`).

## Безопасность

Об уязвимостях сообщайте закрыто, как описано в [SECURITY.md](./SECURITY.md); пожалуйста, не открывайте для этого публичный issue.

## Лицензия

[MIT](./LICENSE) © 2026 Hoshino Tatsuya
