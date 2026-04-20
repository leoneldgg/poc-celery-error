"""FastAPI app mínima con lifespan — igual estructura que invbroker."""

from contextlib import asynccontextmanager

from fastapi import FastAPI

from src.fake_db import close_db, init_db


@asynccontextmanager
async def lifespan(application: FastAPI):
    await init_db()
    yield
    await close_db()


app = FastAPI(lifespan=lifespan)


@app.get("/query")
async def run_query(sql: str = "SELECT 1"):
    """Endpoint que dispara la task Celery en modo eager."""
    from src.tasks import query_task

    result = query_task.delay(sql)
    return {"result": result.get()}
