"""
ESCENARIO 1 — Mínimo posible: muestra directamente qué es el error.

El error "got Future attached to a different loop" ocurre cuando:
  1. Un asyncio.Task PENDIENTE se crea en el loop A (el del test / del worker)
  2. Intentás awaitarlo en el loop B (un loop nuevo creado por asyncio.run())

Nota Python 3.10+:
  asyncio.Future ya resuelto NO lanza este error — Python 3.10 quitó la validación
  para futures completados. Pero asyncio.Task PENDIENTE sí lo sigue lanzando porque
  tiene callbacks registrados en el loop original.

  En asyncpg esto ocurre con el connection pool: las conexiones tienen tasks/readers
  pendientes atados al loop de inicialización.
"""

import asyncio
import pytest


def test_future_ya_resuelto_no_da_error_en_python313():
    """
    Control: en Python 3.10+, un Future YA RESUELTO puede awaitearse
    desde otro loop sin error. Por eso el bug no siempre es obvio.
    """
    loop_a = asyncio.new_event_loop()
    fut = loop_a.create_future()
    fut.set_result("ya terminé")  # ← resuelto antes de cambiar de loop

    async def usar():
        return await fut

    loop_b = asyncio.new_event_loop()
    try:
        result = loop_b.run_until_complete(usar())
        assert result == "ya terminé"  # funciona porque ya estaba resuelto
    finally:
        loop_a.close()
        loop_b.close()


def test_task_pendiente_si_da_error():
    """
    REPRODUCED: awaitar en loop B una Task PENDIENTE creada en loop A.

    Esto es exactamente lo que pasa con asyncpg: el pool tiene tasks/readers
    en vuelo (pendientes) cuando la task Celery intenta usarlos desde otro loop.

    Resultado: RuntimeError "got Future <Task...> attached to a different loop"
    """
    loop_a = asyncio.new_event_loop()

    async def long_running():
        await asyncio.sleep(3600)  # simula conexión asyncpg viva

    task_en_a = loop_a.create_task(long_running())

    async def usar_task_ajena():
        # En el contexto del proyecto: await de una conexión asyncpg del pool
        return await task_en_a  # ← BOOM

    loop_b = asyncio.new_event_loop()
    try:
        with pytest.raises(RuntimeError, match="attached to a different loop"):
            loop_b.run_until_complete(asyncio.wait_for(usar_task_ajena(), timeout=1))
    finally:
        task_en_a.cancel()
        try:
            loop_a.run_until_complete(task_en_a)
        except (asyncio.CancelledError, Exception):
            pass
        loop_a.close()
        loop_b.close()
