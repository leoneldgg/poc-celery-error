"""
Simula una "conexión de base de datos async" ligada al event loop donde fue inicializada.
Reproduce el comportamiento de asyncpg/aioodbc.

La clave: asyncio.Task pendiente (coro que aún no terminó) queda atado al loop
en el que fue creado via loop.create_task(). Si intentás awaitearlo en un loop
diferente → RuntimeError: "got Future attached to a different loop"

En asyncpg esto ocurre con las conexiones del pool: el pool crea tasks/futures
en el loop de inicialización. Si run_async() los awaita en un loop distinto → explota.
"""

from __future__ import annotations

import asyncio

_initialized_in_loop: asyncio.AbstractEventLoop | None = None
_connection_task: asyncio.Task[str] | None = None


async def _keep_alive() -> str:
    """Simula el 'handshake' de una conexión asyncpg: una tarea de larga duración."""
    # asyncpg crea readers/writers que se quedan vivos mientras la conexión existe.
    # Aquí simulamos con una tarea que dura mientras exista la "conexión".
    await asyncio.sleep(3600)  # se cancela en close_db()
    return "connection alive"


async def init_db() -> None:
    """Inicializa la 'conexión'. Debe llamarse desde el event loop del test/app."""
    global _connection_task, _initialized_in_loop

    loop = asyncio.get_running_loop()
    _initialized_in_loop = loop

    # Crea una Task ligada a ESTE loop — simula el connection pool de asyncpg
    _connection_task = loop.create_task(_keep_alive())

    print(f"\n[fake_db] init_db() en loop id={id(loop):#x}")


async def query(sql: str) -> str:
    """
    Ejecuta una 'query'. Internamente awaita la connection task.

    Si query() se llama desde un loop DIFERENTE al de init_db() →
    RuntimeError: "got Future <Task...> attached to a different loop"
    """
    global _connection_task, _initialized_in_loop

    if _connection_task is None:
        raise RuntimeError("DB no inicializada. Llamá init_db() primero.")

    current_loop = asyncio.get_running_loop()
    print(
        f"[fake_db] query() en loop id={id(current_loop):#x}, "
        f"task creado en loop id={id(_initialized_in_loop):#x}"
    )

    if current_loop is not _initialized_in_loop:
        # Forzamos el error que asyncpg generaría al awaitar en el loop equivocado
        # asyncio.Task tiene __await__ que llama ensure_future en el running loop,
        # y eso detecta que la task pertenece a otro loop.
        await _connection_task  # ← BOOM: attached to a different loop

    return f"Result({sql})"


async def close_db() -> None:
    global _connection_task, _initialized_in_loop
    if _connection_task and not _connection_task.done():
        _connection_task.cancel()
        try:
            await _connection_task
        except asyncio.CancelledError:
            pass
    _connection_task = None
    _initialized_in_loop = None
