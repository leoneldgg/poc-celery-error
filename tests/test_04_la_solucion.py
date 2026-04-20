"""
ESCENARIO 4 — Las soluciones correctas para cada contexto.

SOLUCIONES:

  A) Awaitar directamente (no pasar por run_async en tests):
     Si los tests llaman la lógica async directamente, sin Celery, simplemente
     `await query()` funciona. Es la solución más simple para tests.

  B) anyio worker thread real (solución de producción):
     Strategy 1 funciona en FastAPI porque las requests se manejan en
     anyio.to_thread.run_sync() worker threads. Aquí simulamos eso.

  C) Recursos independientes por task (NullPool pattern):
     Cada task inicializa y cierra sus propios recursos. Sin estado compartido.
     Funciona con Strategy 3 en worker real. Es el patrón del proyecto (NullPool).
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


# ── SOLUCIÓN A: awaitar directamente ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_solucion_a_await_directo():
    """
    Awaitar directamente en el loop correcto (el del test) → funciona.
    Aplica cuando los tests testean la lógica async sin pasar por Celery.
    """
    result = await query("SELECT 1")
    assert result == "Result(SELECT 1)"


# ── SOLUCIÓN B: anyio worker thread real ─────────────────────────────────────

@pytest.mark.asyncio
async def test_solucion_b_anyio_desde_worker_thread_real():
    """
    anyio.from_thread.run() funciona cuando se llama desde un thread creado
    con anyio.to_thread.run_sync(). Esto es exactamente lo que hace FastAPI
    internamente para manejar requests HTTP.

    La clave: anyio registra el token del event loop en el thread-local del
    worker thread, y anyio.from_thread.run() lo usa para volver al loop correcto.
    """
    import anyio

    result_container: list[str] = []

    async def _main():
        def _sync_task():
            from anyio.from_thread import run as anyio_run

            async def _awaiter():
                return await query("SELECT from worker thread")

            # Strategy 1 funciona aquí: estamos en un anyio worker thread
            result = anyio_run(_awaiter)
            result_container.append(result)

        # anyio.to_thread.run_sync lanza _sync_task en un worker thread con contexto anyio
        await anyio.to_thread.run_sync(_sync_task)

    await _main()
    assert result_container[0] == "Result(SELECT from worker thread)"


# ── SOLUCIÓN C: recursos independientes (NullPool pattern) ───────────────────

def test_solucion_c_recursos_independientes_en_contexto_sync():
    """
    Una task que inicializa sus propios recursos en el loop que la ejecuta.
    Sin estado compartido entre loops. Es el patrón NullPool del proyecto:
    cada task crea su conexión, la usa y la cierra.

    Funciona con Strategy 3 (asyncio.run()) en el worker Celery real.
    """
    async def task_con_recursos_propios() -> str:
        # Inicializa recursos frescos en el loop nuevo — no depende de ninguno externo
        await init_db()  # re-init en el nuevo loop
        try:
            return await query("SELECT from proprio loop")
        finally:
            await close_db()

    # Llamada desde contexto sync (como en worker Celery real sin ALWAYS_EAGER)
    # asyncio.run() crea un loop nuevo y los recursos se crean en ese mismo loop
    result = asyncio.run(task_con_recursos_propios())
    assert result == "Result(SELECT from proprio loop)"
