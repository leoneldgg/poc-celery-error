"""Tasks Celery que usan run_async() para ejecutar lógica async — igual que el proyecto."""

from src.async_support import run_async
from src.celery_app import app


@app.task(bind=True, name="poc.tasks.query_task")
def query_task(self, sql: str) -> str:
    """Task sync que ejecuta una query async via run_async()."""

    async def _run() -> str:
        from src.fake_db import query
        return await query(sql)

    return run_async(_run())
