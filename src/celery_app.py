"""Celery app mínimo con ALWAYS_EAGER activado (igual que el proyecto con debug local)."""

from celery import Celery

app = Celery("poc")

app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    # Sin broker real: las tasks corren síncronamente en el mismo proceso
    task_always_eager=True,
    task_eager_propagates=True,
)
