from __future__ import annotations

from importlib.util import find_spec
from typing import Annotated, Any

from pydantic import BeforeValidator, ConfigDict, Field, PositiveInt, SerializeAsAny, Strict

from ..migration import _airflow_3
from ..utils import CallablePath
from .base import BaseModel
from .task import Task

__all__ = ("TaskGroup", "TaskLoop")


class TaskLoop(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_iterations: Annotated[PositiveInt, Strict()]
    until: CallablePath | None = None


class TaskGroup(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_id: str | None = Field(default=None, description="ID of the native Airflow TaskGroup")
    tasks: dict[str, SerializeAsAny[Task | TaskGroup]] = Field(min_length=1)
    dependencies: Annotated[list[str], BeforeValidator(lambda v: [v] if isinstance(v, str) else v)] = Field(default_factory=list)
    tooltip: str = ""
    loop: TaskLoop | None = None

    @property
    def operator(self) -> type:
        """Expose the native class for airflow-config's operator lookup."""
        if not find_spec("airflow"):
            return type(self)
        if _airflow_3():
            from airflow.sdk import TaskGroup as NativeTaskGroup
        else:
            from airflow.utils.task_group import TaskGroup as NativeTaskGroup
        return NativeTaskGroup

    def instantiate(self, **kwargs):
        from .instantiate.dag import _instantiate_tasks

        if not self.task_id:
            raise ValueError("TaskGroup requires a task ID")
        if _airflow_3():
            from airflow.sdk import task_group
        else:
            from airflow.decorators import task_group

        def body():
            _instantiate_tasks(self.tasks, **kwargs)

        factory = task_group(group_id=self.task_id, tooltip=self.tooltip, dag=kwargs["dag"])(body)
        if self.loop is None:
            return factory()
        run_loop = getattr(factory, "loop", None)
        if run_loop is None:
            raise ValueError("Task loops require Airflow 3.4")
        until: Any = self.loop.until
        return run_loop(max_iterations=self.loop.max_iterations, until=until)
