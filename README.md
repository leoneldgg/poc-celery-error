# POC: "got attached to another loop"

> **¿Qué es esto?**
> Un proyecto de prueba que reproduce y explica el error que aparece en `invbroker-hexgonal`
> al combinar Celery con código async en modo debug local (`TASK_ALWAYS_EAGER=True`).

---

## El error en una oración

Cuando Celery intenta ejecutar código async, crea un **nuevo event loop**. Pero los recursos
de base de datos (conexiones asyncpg, aioodbc) ya fueron creados en **otro event loop**.
Un loop no puede usar los recursos del otro → crash o deadlock.

---

## Conceptos previos: ¿qué es un event loop?

Pensalo como un **despachador de turnos**. El código async en Python no corre varias
cosas a la vez — corre una sola cosa, y cuando esa cosa dice "esperá, voy a hacer I/O",
el despachador le da el turno a otra.

```
EVENT LOOP (despachador)
│
├── turno 1: request HTTP del usuario A  →  "esperando DB..."
│                                                    ↓
├── turno 2: request HTTP del usuario B  →  "procesando..."
│                                                    ↓
├── turno 3: respuesta de DB para usuario A  →  "listo, respondo"
│
└── ...
```

Cada conexión de base de datos, cada socket, cada "recurso async" queda **registrado
en el loop que lo creó**. Si intentás usar ese recurso desde otro loop, no sabe quién
sos → error.

---

## El escenario del proyecto

El proyecto usa esta arquitectura en modo debug local:

```
┌─────────────────────────────────────────────────────────┐
│  PROCESO PYTHON (modo debug con TASK_ALWAYS_EAGER=True) │
│                                                         │
│  ┌──────────────┐    dispara task    ┌───────────────┐  │
│  │   FastAPI    │ ─────────────────► │  Celery Task  │  │
│  │  (asyncio)   │   (síncrono,       │  (sync def)   │  │
│  │              │    sin broker)     │               │  │
│  └──────────────┘                    └───────────────┘  │
│         │                                   │           │
│      Loop A                           run_async()       │
│    (el de la app)                    ¿qué loop uso?     │
└─────────────────────────────────────────────────────────┘
```

Con `TASK_ALWAYS_EAGER=True`, Celery **no usa RabbitMQ**. La task se ejecuta
directo en el mismo proceso, sincrónicamente. Es útil para debuggear con breakpoints.

El problema: la task es una función `def` (sync), pero adentro necesita llamar código
async (queries a la DB). Para eso existe `run_async()`.

---

## Cómo funciona `run_async()`

`run_async()` es un puente entre el mundo sync de Celery y el mundo async de la app.
Prueba tres estrategias en orden:

```
run_async(coro)
    │
    ├─ Strategy 1: anyio.from_thread.run()
    │      "Mandá el coro al loop principal desde este worker thread"
    │      ✅ Funciona en FastAPI (requests corren en AnyIO worker threads)
    │      ❌ Falla en tests (no estamos en un worker thread)
    │
    ├─ Strategy 2: run_coroutine_threadsafe() + future.result()
    │      "Programá el coro en el loop que está corriendo y esperá"
    │      ❌ Falla en tests: bloquea el thread del loop → DEADLOCK
    │
    └─ Strategy 3: asyncio.run()
           "Creá un loop nuevo y corré el coro ahí"
           ✅ Funciona en el worker Celery real (no hay loop previo)
           ❌ Falla si los recursos de DB fueron creados en otro loop
```

---

## Los dos fallos

### Fallo 1: DEADLOCK (lo que pasa en tests)

Este es el **fallo real** que se ve en el proyecto. El test se cuelga para siempre.

```
TIMELINE — test async con ALWAYS_EAGER

Thread principal (= thread del event loop del test)
│
│  [1] pytest-asyncio crea el loop del test
│       └── asyncio Loop A arranca
│
│  [2] fixture `app` corre lifespan()
│       └── init_db() → crea conexión atada a Loop A
│
│  [3] test llama: await client.get("/query")
│       └── Loop A ejecuta el request handler de FastAPI
│
│  [4] handler llama: query_task.delay(sql)   ← llamada SÍNCRONA
│       └── Celery (eager) ejecuta la task en el mismo thread
│
│  [5] task llama: run_async(_run())
│       ├── Strategy 1: falla (no es worker thread)
│       └── Strategy 2: run_coroutine_threadsafe(_run(), Loop A)
│                        └── programa _run() en Loop A ✓
│                            future.result()  ← BLOQUEA EL THREAD
│                                    │
│                                    ▼
│  ╔══════════════════════════════════════╗
│  ║  DEADLOCK                           ║
│  ║                                     ║
│  ║  future.result() espera que         ║
│  ║  Loop A ejecute _run()              ║
│  ║                                     ║
│  ║  Loop A no puede ejecutar _run()    ║
│  ║  porque su thread está bloqueado    ║
│  ║  en future.result()                 ║
│  ║                                     ║
│  ║  Se esperan el uno al otro          ║
│  ║  para siempre. 🔒                   ║
│  ╚══════════════════════════════════════╝
```

### Fallo 2: "attached to a different loop" (contexto sync)

Este ocurre cuando la task se llama desde un contexto **sin loop corriendo**
(test sync, script de línea de comando, etc.) pero los recursos fueron creados
en otro loop.

```
TIMELINE — contexto sync con recursos pre-existentes

[1] Somewhere, Loop A inicializó la conexión de DB
     └── _connection_task creada en Loop A  (asyncpg pool, aioodbc session, etc.)

[2] run_async() es llamado sin loop running
     ├── Strategy 1: falla
     ├── Strategy 2: no hay loop running → falla
     └── Strategy 3: asyncio.run() crea Loop B  ← NUEVO LOOP

[3] La coroutine corre en Loop B
     └── await _connection_task   ← la task vive en Loop A!

[4] Python detecta el conflicto:
     ╔══════════════════════════════════════════════════════╗
     ║  RuntimeError:                                      ║
     ║  Task/Future got attached to a different loop       ║
     ║                                                     ║
     ║  Loop B: "este recurso no es mío, no lo conozco"   ║
     ╚══════════════════════════════════════════════════════╝
```

---

## Por qué en producción no hay problema

En el **worker Celery real** (sin `ALWAYS_EAGER`), el flujo es limpio:

```
WORKER CELERY REAL

[1] El worker arranca (proceso nuevo, sin event loop)

[2] worker_process_init signal
     └── asyncio.run(bootstrap_worker())
          └── Loop A se crea AQUÍ
               └── init_db() → conexión atada a Loop A ✓

[3] Task recibe mensaje de RabbitMQ
     └── run_async(_run())
          ├── Strategy 1: falla (no worker thread anyio)
          ├── Strategy 2: no hay loop running → falla
          └── Strategy 3: asyncio.run() crea Loop B

          ESPERA... ¿no debería fallar igual?

[4] La diferencia: en el worker real, cada task
    re-inicializa sus recursos DENTRO del asyncio.run()
     └── Loop B crea sus propias conexiones
          └── TODO vive en Loop B ✓

    (El proyecto usa NullPool: sin pool persistente,
     cada task conecta y desconecta por su cuenta)
```

```
RESUMEN VISUAL

Modo ALWAYS_EAGER (tests):          Worker Celery real:
                                    
  Loop A (test)                       (sin loop previo)
    ├── Conexión DB ──────────┐          asyncio.run()
    └── task corre aquí       │            └── Loop B
         └── run_async()      │                 ├── Conexión DB
              └── Loop B ◄────┘                 └── task corre aquí
                   └── await conexión               └── run_async()
                        de Loop A = 💥                   └── await conexión
                                                              de Loop B = ✅
```

---

## Por qué Python 3.10+ cambió las cosas (y por qué aún falla)

En Python ≤3.9, **cualquier** `asyncio.Future` guardaba referencia a su loop y
explotaba al usarse desde otro. En Python 3.10+, los Futures simples ya no hacen
esa validación.

**Pero** `asyncio.Task` (subclase de Future) sigue atado a su loop mientras esté
**pendiente** (no terminado). Las conexiones de asyncpg tienen tasks/readers
pendientes mientras la conexión está viva → el error se mantiene.

```
Future ya resuelto    →  Python 3.10+ lo permite entre loops  ✅
Task pendiente        →  Sigue fallando en cualquier versión   ❌
asyncpg connection    →  Tiene tasks pendientes → sigue falla ❌
```

---

## Dónde ocurren estos fallos en el proyecto original

A continuación, los archivos exactos de `invbroker-hexgonal` donde cada escenario
se puede disparar.

---

### Fallo 1 — DEADLOCK: endpoint que ejecuta tasks síncronamente

**Archivo:** `src/admin/infrastructure/api/celery_task_result_router.py`

```python
# línea 55 — endpoint sync (def, no async def)
def execute_celery_task(body: ExecuteCeleryTaskRequest):

    task = resolve_allowed_task(body.task_name)

    async_result = task.apply_async(   # ← línea 71
        args=...,
        kwargs=...,
    )
```

Con `TASK_ALWAYS_EAGER=True`, `apply_async()` ejecuta la task **ahí mismo**,
de forma síncrona. Si el test llama este endpoint via `await client.post(...)`,
el loop del test queda bloqueado esperando que `run_async()` termine.

```
TEST ASYNC
  └── await client.post("/v1_0/admin/celery-tasks/execute")
         └── execute_celery_task()  ← sync, corre en thread pool de FastAPI
                └── task.apply_async()  ← eager: corre la task inmediatamente
                       └── run_async(coro)
                              └── Strategy 2: future.result() ← BLOQUEA EL THREAD
                                             del loop del test → DEADLOCK
```

Las tasks que más probablemente disparan esto son las que usan lógica async:

| Task | Archivo | Riesgo |
|---|---|---|
| `send_boleto_mail_task` | `src/admin/tasks/send_boleto_mail_task.py` | Alto — usa `BoletoMailService` con sesiones async de SQLAlchemy |
| `db_probe_task` | `src/base_lib/tasks/db_probe_task.py` | Alto — usa `AsyncSessionFactory` del DI container directamente |
| `sample_async_task` | `src/base_lib/tasks/sample_tasks.py` | Bajo — solo usa `asyncio.sleep()`, sin recursos de DB |

---

### Fallo 2 — "attached to a different loop": DI container inicializado en el loop equivocado

**Archivos involucrados:**

```
src/base_lib/celery_app.py          ← dónde se inicializa el worker (solo en worker real)
src/admin/tasks/send_boleto_mail_task.py   ← usa el DI container (lazy, en el primer uso)
src/base_lib/tasks/db_probe_task.py        ← ídem
```

En modo `ALWAYS_EAGER`, la señal `worker_process_init` **nunca se dispara**
(porque no hay proceso de worker separado). Los containers se inicializan la primera
vez que la task los llama, dentro del loop que esté corriendo en ese momento.

```
celery_app.py — líneas 59-73:

@worker_process_init.connect       ← esta señal NO dispara con ALWAYS_EAGER
def init_db_for_worker(**kwargs):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(bootstrap_worker())   ← inicialización que no ocurre
```

Lo que pasa en cambio:

```
[1] FastAPI arranca → Loop A (el de uvicorn)
     └── lifespan() → init_db() → conexiones asyncpg/aioodbc ligadas a Loop A

[2] Test dispara endpoint → task.apply_async() → eager
     └── send_boleto_mail_task / db_probe_task
          └── get_admin_container()  ← primer uso: DI se inicializa en el loop actual
               └── AsyncSessionFactory, aioodbc sessions → ligados a Loop A

[3] run_async() intenta ejecutar con un loop distinto:

    Si Strategy 3 llega a correr (asyncio.run()):
         └── Loop B intenta usar sesiones de Loop A
              └── RuntimeError: "got Future attached to a different loop"
```

**El punto exacto** donde el conflicto se materializa es en `db_probe_task.py` línea 52:

```python
async with session_factory() as session:     # ← línea 52
    row = await session.execute(...)         # ← session fue creada en Loop A,
                                             #    corriendo en Loop B = BOOM
```

Y en `send_boleto_mail_task.py` línea 57:

```python
return await service.execute(...)    # ← BoletoMailService abre sesiones async
                                     #    que pertenecen al loop original
```

---

### Por qué los tests NO fallan con "attached to a different loop" sino con deadlock

Porque Strategy 2 siempre llega antes que Strategy 3 en el contexto de un test async.
El loop del test está corriendo → `asyncio.get_running_loop()` tiene éxito → Strategy 2
intenta ejecutar → `future.result()` bloquea → deadlock.

Strategy 3 solo llega si `asyncio.get_running_loop()` falla (ningún loop corriendo),
que es el caso de un script sync o una shell interactiva. En ese contexto sí aparece
el error "attached to a different loop".

```
Contexto                          Estrategia que ejecuta   Error resultante
────────────────────────────────  ───────────────────────  ──────────────────────
Test async (pytest-asyncio)       Strategy 2               DEADLOCK (test cuelga)
Script sync / shell               Strategy 3               attached to diff. loop
Worker Celery real (producción)   Strategy 3               ✅ funciona (NullPool)
FastAPI con anyio (producción)    Strategy 1               ✅ funciona
```

---

## Las soluciones

### Para tests: no pasar por `run_async()`

Si el test quiere verificar la lógica de la task, testear la función async directamente:

```python
# ❌ Problemático: pasa por Celery eager → run_async → deadlock
async def test_algo(client):
    response = await client.get("/endpoint-que-dispara-task")

# ✅ Correcto: testear la lógica async directo, sin Celery en el medio
async def test_algo():
    result = await la_logica_async_de_la_task(param="valor")
    assert result == ...
```

### Para tests de integración: usar anyio worker thread

Si necesitás que la task pase por Celery, simular el contexto de FastAPI:

```python
import anyio

async def test_task_via_anyio_thread():
    def ejecutar_task():
        # Desde acá, Strategy 1 funciona: estamos en un worker thread anyio
        query_task.delay("SELECT 1")

    await anyio.to_thread.run_sync(ejecutar_task)
```

### En producción: NullPool (ya implementado)

El proyecto ya usa `NullPool` en el worker: cada task crea y destruye su propia
conexión. No hay pool compartido entre tasks → no hay recursos atados a un loop
anterior. Strategy 3 (`asyncio.run()`) funciona limpio.

---

## Estructura del POC

```
poc-celery-loop/
├── src/
│   ├── celery_app.py      Celery con task_always_eager=True
│   ├── async_support.py   run_async() — copia exacta del proyecto
│   ├── fake_db.py         Simula asyncpg: una Task pendiente atada a un loop
│   ├── tasks.py           Task Celery que usa run_async()
│   └── app.py             FastAPI con lifespan que inicializa la DB
│
└── tests/
    ├── test_01_bare_minimum.py           El error en asyncio puro (sin Celery ni FastAPI)
    ├── test_02_celery_eager_via_endpoint.py  El bug real del proyecto (xfail=deadlock)
    ├── test_03_diagnostico.py            Cada estrategia de run_async aislada
    └── test_04_la_solucion.py            Las soluciones funcionando
```

## Cómo correr

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[test]"
.venv/bin/pytest tests/ -v
```

Salida esperada: `9 passed, 1 xfailed`

El `xfail` es el deadlock real — está marcado para no colgar la suite.
Para verlo en acción (interrumpir con `ctrl+c`):

```bash
.venv/bin/pytest tests/test_02_celery_eager_via_endpoint.py::test_query_via_endpoint_falla_con_deadlock -v -p no:xfail
```
