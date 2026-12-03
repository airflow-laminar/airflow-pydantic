from importlib.util import find_spec
from logging import getLogger
from typing import TYPE_CHECKING, Any, cast

from pydantic import BaseModel

if TYPE_CHECKING:
    from ..dag import Dag

__all__ = ("DagInstantiateMixin",)

have_airflow_config = find_spec("airflow_config") is not None

_log = getLogger(__name__)


class DagInstantiateMixin:
    def instantiate(self: "Dag", **kwargs):
        # NOTE: accept dag as an argument
        dag_instance = kwargs.pop("dag", None)
        config_instance = kwargs.pop("config", None)

        if dag_instance and config_instance:
            raise ValueError(
                "Cannot provide both 'dag' and 'config' arguments.Please provide only one as Configration instance will override the DAG instance."
            )

        if not self.dag_id and dag_instance:
            # If a DAG instance is provided, we will use its dag_id
            self.dag_id = dag_instance.dag_id

        elif not self.dag_id:
            raise ValueError("dag_id must be set to instantiate a DAG")

        if config_instance:
            # NOTE: If airflow_config is available, we will use it to instantiate the DAG
            # Note that airflow_config.Configuration.apply is going to re-call this method,
            # so we want to take care to not do everything twice.
            if have_airflow_config:
                from airflow_config import DAG as AirflowConfigDAG, Configuration

                if isinstance(config_instance, Configuration):
                    # If a config instance is provided, we will use the airflow_config DAG wrapper
                    _log.info("Using airflow_config.Configuration instance: %s", config_instance)

                    # Config instance is applied last and overrides `self`, so update ourselves if
                    # we find ourselves in the DAG and log info aobut it
                    if self.dag_id in config_instance.dags:
                        _log.info("DAG %s found in airflow_config.Configuration instance, applying its settings.", self.dag_id)
                        config_dag = config_instance.dags[self.dag_id]
                        for k, v in config_dag.model_dump(exclude_unset=True, exclude_defaults=True, exclude=["type_", "tasks"]).items():
                            _log.info("DAG %s overriding %s with value: %s", self.dag_id, k, v)
                            setattr(self, k, v)

                        # Finish here and let the config instance handle the instantiation
                        if not dag_instance:
                            return AirflowConfigDAG(dag_id=self.dag_id, config=config_instance)
                else:
                    # Config provided as an argument but wrong type
                    raise TypeError(f"config must be an instance of airflow_config.Configuration, got {type(config_instance)} instead.")
            else:
                # If airflow_config is not available, we will use the Airflow DAG class directly
                _log.warning("airflow_config is not available. Using AirflowDAG directly without configuration support.")

        # NOTE: accept dag as an argument to allow for instantiation from airflow-config
        if not dag_instance:
            # NOTE: defer import
            from airflow.models import DAG as AirflowDAG

            # Handle Schedule
            if isinstance(self.schedule, BaseModel):
                schedule = self.schedule.instance()
            else:
                schedule = self.schedule
            dag_options = self.model_dump(exclude_unset=True, exclude=["type_", "schedule", "tasks", "dag_id", "enabled"])
            if self.default_args is not None:
                dag_options["default_args"] = self.default_args.instantiate_kwargs()
            dag_instance = AirflowDAG(
                dag_id=self.dag_id,
                schedule=cast(Any, schedule),
                **dag_options,
                **kwargs,
            )

        assert self.tasks is not None
        with dag_instance:
            _log.info("Available tasks: %s\nInstantiating tasks for DAG: %s", list(self.tasks), self.dag_id)
            _instantiate_tasks(self.tasks, dag=dag_instance, **kwargs)
        return dag_instance

    def __enter__(self: "Dag"):
        """
        Allows the DagInstantiateMixin to be used as a context manager.
        """
        with self.instantiate() as dag_instance:
            return dag_instance

    def __exit__(self, exc_type, exc_value, traceback):
        """
        Allows the DagInstantiateMixin to be used as a context manager.
        """
        if exc_type is not None:
            _log.error("An error occurred during DAG instantiation: %s", exc_value)
        return False


def _instantiate_tasks(tasks, **kwargs):
    instances = {}
    task_ids = set()
    for key, task in tasks.items():
        if not key:
            raise ValueError("task_id must be set to instantiate a task")
        if task.task_id is None:
            task = task.model_copy(update={"task_id": key})
        if task.task_id in task_ids:
            raise ValueError(f"Duplicate task_id found: {task.task_id}. Task IDs must be unique within a group.")
        task_ids.add(task.task_id)
        instances[key] = task.instantiate(**kwargs)

    upstream_nodes = {task.task_id or key: instances[key] for key, task in tasks.items()} | instances
    for key, task in tasks.items():
        for dependency in task.dependencies or []:
            dep, attr = dependency if isinstance(dependency, tuple) else (dependency, None)
            if dep not in upstream_nodes:
                raise ValueError(f"Task Dependency not found for task {task.task_id or key}: {dep}")
            upstream = upstream_nodes[dep]
            if attr:
                upstream = getattr(upstream, attr)
            upstream >> instances[key]
