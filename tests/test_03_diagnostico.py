"""
ESCENARIO 3 — Diagnóstico: qué hace cada estrategia de run_async en el contexto del test.

Setup: pytest-asyncio con asyncio_default_fixture_loop_scope="function" (igual que el proyecto).
El fixture db inicializa una Task de conexión atada al loop del test.

FLUJO REAL en el proyecto con ALWAYS_EAGER + test async:

  El test llama await client.get("/query")
  → FastAPI maneja el request en el loop del test (vía ASGITransport síncrono)
  → El handler llama query_task.delay() (sync, Celery eager)
  → La task llama run_async(_run())
  → Estamos en el thread del loop, en medio de un step

  Strategy 1: anyio.from_thread.run()
    Lanza NoEventLoopError (subclase de RuntimeError) → capturada → siguiente estrategia

  Strategy 2: run_coroutine_threadsafe + future.result()
    get_running_loop() → OK (hay un loop corriendo)
    run_coroutine_threadsafe → programa el coro
    future.result() → BLOQUEA el thread del loop → DEADLOCK ← ESTE ES EL FALLO REAL

  Strategy 3: asyncio.run()  [solo alcanzable si no hay loop running]
    Crea loop nuevo → awaita resources del loop del test → "attached to a different loop"
    En el proyecto: ocurre cuando la task es llamada desde un contexto sync
    (ej: test sync, script, o worker real con recursos de otro loop pre-existentes)
"""

import asyncio
import threading
import pytest
from src.fake_db import init_db, close_db, query


@pytest.fixture(autouse=True)
async def db():
    await init_db()
    yield
    await close_db()


# ── Estrategia 1: anyio.from_thread.run() ─────────────────────────────────────

@pytest.mark.asyncio
async def test_strategy1_anyio_falla_fuera_de_worker_thread():
    """
    anyio.from_thread.run() lanza NoEventLoopError (subclase de RuntimeError)
    cuando no se está en un AnyIO worker thread.
    En run_async() esto es capturado por `except RuntimeError` → cae a Strategy 2.
    """
    from anyio import NoEventLoopError
    from anyio.from_thread import run as anyio_run

    async def _awaiter():
        return await query("SELECT 1")

    # NoEventLoopError IS-A RuntimeError → el except en run_async lo captura
    with pytest.raises(NoEventLoopError, match="Not running inside an AnyIO worker thread"):
        anyio_run(_awaiter)


# ── Estrategia 2: run_coroutine_threadsafe ────────────────────────────────────

@pytest.mark.asyncio
async def test_strategy2_deadlock_si_bloqueamos_loop_thread():
    """
    ESTE ES EL FALLO REAL EN EL PROYECTO con ALWAYS_EAGER + test async.

    run_coroutine_threadsafe() programa el coro en el loop corriente.
    Luego future.result() BLOQUEA el thread — que ES el loop thread.

    El loop no puede procesar el coro porque su thread está bloqueado esperando
    que el coro termine. Deadlock perfecto.

    Timeout de 0.5s para no colgar el test.
    """
    import concurrent.futures

    loop = asyncio.get_running_loop()

    async def _coro():
        return await query("SELECT 1")

    fut = asyncio.run_coroutine_threadsafe(_coro(), loop)

    with pytest.raises(concurrent.futures.TimeoutError):
        fut.result(timeout=0.5)  # Deadlock: nunca completa


# ── Estrategia 3: asyncio.run() — desde contexto sync ────────────────────────

def test_strategy3_wrong_loop_desde_contexto_sync():
    """
    Strategy 3 solo es alcanzable cuando NO hay un loop running (contexto sync).
    asyncio.run() crea un loop NUEVO (loop B).
    query() awaita _connection_task: Task PENDIENTE creada en loop A (el setup loop).
    → RuntimeError: "got Future <Task...> attached to a different loop"

    En el proyecto esto ocurre cuando:
    - Un test sync llama una task con eager mode y recursos pre-inicializados
    - El worker real tiene recursos "contaminados" de un loop anterior
    """
    import src.fake_db as fake_db

    # Loop A: inicializa los recursos (simula el loop del setup/fixture)
    loop_a = asyncio.new_event_loop()

    async def _setup():
        loop = asyncio.get_running_loop()
        task = loop.create_task(_keep_alive_local())
        fake_db._connection_task = task
        fake_db._initialized_in_loop = loop

    async def _keep_alive_local():
        await asyncio.sleep(3600)

    loop_a.run_until_complete(_setup())

    async def _coro():
        return await query("SELECT 1")

    # Desde contexto sync → Strategy 3: asyncio.run() crea loop B
    # loop B != loop A donde vive _connection_task → error
    with pytest.raises(RuntimeError, match="attached to a different loop"):
        asyncio.run(_coro())

    # Cleanup: cancelar la task en su loop original
    task = fake_db._connection_task
    if task and not task.done():
        loop_a.call_soon_threadsafe(task.cancel)
        loop_a.run_until_complete(asyncio.sleep(0))
    fake_db._connection_task = None
    fake_db._initialized_in_loop = None
    loop_a.close()
