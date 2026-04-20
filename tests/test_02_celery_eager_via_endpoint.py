"""
ESCENARIO 2 — El bug tal como ocurre en el proyecto.

Setup:
  - pytest-asyncio con asyncio_default_fixture_loop_scope="function" (igual que el proyecto)
  - El fixture `app` ejecuta lifespan() en el event loop del test → init_db() crea
    una asyncio.Task atada a ese loop
  - El endpoint llama a query_task.delay() (Celery eager mode)
  - La task llama run_async(_run())
  - Estamos en el thread del loop, en medio del step del handler HTTP

  Strategy 1 (anyio.from_thread.run):
    → NoEventLoopError (subclase RuntimeError): no estamos en worker thread anyio → capturada

  Strategy 2 (run_coroutine_threadsafe + future.result()):
    → asyncio.get_running_loop() devuelve el loop del test ✓
    → run_coroutine_threadsafe() programa el coro en ese loop ✓
    → future.result() BLOQUEA el thread del loop → DEADLOCK PERMANENTE ✗

  Strategy 3 (asyncio.run()):
    Nunca alcanzada desde contexto async (Strategy 2 bloquea primero,
    o Python levanta "asyncio.run() cannot be called from a running event loop")

RESULTADO: el test CUELGA indefinidamente (deadlock).
  El fixture del endpoint crea la tarea en el loop del test.
  La task bloquea ese mismo loop esperando que el loop complete la tarea.
  El loop no puede completar la tarea porque está bloqueado.

NOTA: Este test está marcado como xfail para que la suite no cuelgue.
      Para ver el deadlock en acción: correr este test solo sin timeout.
"""

import pytest


@pytest.mark.xfail(
    reason=(
        "DEADLOCK ESPERADO: run_async Strategy 2 bloquea el loop thread con future.result(). "
        "El test cuelga indefinidamente. Esto reproduce el bug del proyecto con ALWAYS_EAGER."
    ),
    strict=False,
    run=False,  # No ejecutar — colgaría el proceso completo
)
@pytest.mark.asyncio
async def test_query_via_endpoint_falla_con_deadlock(client):
    """
    Llama al endpoint que dispara la task en modo eager.
    ESPERADO: el test CUELGA (deadlock en Strategy 2 de run_async).

    Marcado run=False para no bloquear la suite.
    Para reproducir manualmente:
      pytest tests/test_02_celery_eager_via_endpoint.py -v
      (ctrl+c para interrumpir el deadlock)
    """
    response = await client.get("/query", params={"sql": "SELECT 1"})
    assert response.status_code == 200


@pytest.mark.asyncio
async def test_diagrama_del_deadlock(client):
    """
    Muestra el estado del loop durante el deadlock SIN realmente colgarlo.
    Verifica que el loop está efectivamente corriendo cuando el handler
    intenta ejecutar la task.
    """
    import asyncio

    loop = asyncio.get_running_loop()
    assert loop.is_running(), "El loop del test está corriendo (confirmado)"

    # Verificamos que los recursos están inicializados en este loop
    from src.fake_db import _initialized_in_loop
    assert _initialized_in_loop is loop, (
        "Los recursos fueron inicializados en el mismo loop del test. "
        "Cuando Strategy 2 llame future.result(), bloqueará ESTE loop."
    )
