from collections.abc import Sequence
from logging import getLogger
from types import UnionType
from typing import Literal

from pydantic import BaseModel as PydanticBaseModel, Field, SerializeAsAny, field_validator, model_validator
from pydantic_core import PydanticUndefined

from ..migration import _airflow_3
from ..utils import DatetimeArg, Param, ParamType, ScheduleArg
from .base import BaseModel
from .instantiate import DagInstantiateMixin
from .render import DagRenderMixin
from .task import Task, TaskArgs
from .task_group import TaskGroup

__all__ = (
    "Dag",
    "DagArgs",
    "DagModel",
)


_log = getLogger(__name__)


class DagArgs(BaseModel, validate_assignment=True):
    # DAG args
    # https://airflow.apache.org/docs/apache-airflow/2.10.4/_api/airflow/models/dag/index.html

    # NOTE: All fields here should be default None
    description: str | None = Field(default=None, description="The description for the DAG to e.g. be shown on the webserver")
    schedule: ScheduleArg | None = Field(
        default=None,
        description="Defines the rules according to which DAG runs are scheduled. Can accept cron string, timedelta object, Timetable, or list of Dataset objects. If this is not provided, the DAG will be set to the default schedule timedelta(days=1). See also Customizing DAG Scheduling with Timetables.",
        union_mode="left_to_right",
    )
    start_date: DatetimeArg | None = Field(default=None, description="The timestamp from which the scheduler will attempt to backfill")
    end_date: DatetimeArg | None = Field(default=None, description="A date beyond which your DAG won’t run, leave to None for open-ended scheduling")
    # template_searchpath: Optional[List[str]] = Field(default_factory=None, description="This list of folders (non-relative) defines where jinja will look for your templates. Order matters. Note that jinja/airflow includes the path of your DAG file by default")
    # template_undefined (type[jinja2.StrictUndefined]) – Template undefined type.
    # user_defined_macros (dict | None) – a dictionary of macros that will be exposed in your jinja templates. For example, passing dict(foo='bar') to this argument allows you to {{ foo }} in all jinja templates related to this DAG. Note that you can pass any type of object here.
    # user_defined_filters (dict | None) – a dictionary of filters that will be exposed in your jinja templates. For example, passing dict(hello=lambda name: 'Hello %s' % name) to this argument allows you to {{ 'world' | hello }} in all jinja templates related to this DAG.
    default_args: TaskArgs | None = Field(default=None, description="Default arguments for tasks in the DAG")
    # params (collections.abc.MutableMapping | None) – a dictionary of DAG level parameters that are made accessible in templates, namespaced under params. These params can be overridden at the task level.
    max_active_tasks: int | None = Field(default=None, description="the number of task instances allowed to run concurrently", gt=0)
    max_active_runs: int | None = Field(
        default=None,
        description="maximum number of active DAG runs, beyond this number of DAG runs in a running state, the scheduler won’t create new active DAG runs",
        gt=0,
    )
    # max_consecutive_failed_dag_runs: Optional[int] = Field(default=None, description="maximum number of consecutive failed DAG runs, beyond this the scheduler will disable the DAG")
    # dagrun_timeout (datetime.timedelta | None) – specify how long a DagRun should be up before timing out / failing, so that new DagRuns can be created.
    # sla_miss_callback (None | SLAMissCallback | list[SLAMissCallback]) – specify a function or list of functions to call when reporting SLA timeouts. See sla_miss_callback for more information about the function signature and parameters that are passed to the callback.
    default_view: Literal["grid", "graph", "duration", "gantt", "landing_times"] | None = Field(
        default=None,
        description="Specify DAG default view (grid, graph, duration, gantt, landing_times), default grid",
    )
    orientation: Literal["LR", "TB", "RL", "BT"] | None = Field(
        default=None, description="Specify DAG orientation in graph view (LR, TB, RL, BT), default LR"
    )
    catchup: bool | None = Field(default=None, description="Perform scheduler catchup (or only run latest)? Defaults to False")
    # on_success_callback (None | DagStateChangeCallback | list[DagStateChangeCallback]) – Much like the on_failure_callback except that it is executed when the dag succeeds.
    # on_failure_callback (None | DagStateChangeCallback | list[DagStateChangeCallback]) – A function or list of functions to be called when a DagRun of this dag fails. A context dictionary is passed as a single parameter to this function.
    doc_md: str | None = Field(
        default=None,
        description="Markdown formatted documentation for the DAG. This will be rendered in the UI.",
    )
    params: dict[str, Param] | None = Field(
        default=None,
        description="A dictionary of DAG-level parameters that are made accessible in templates, namespaced under params. These params can be overridden at the task level.",
    )
    # access_control (dict | None) – Specify optional DAG-level actions, e.g., “{‘role1’: {‘can_read’}, ‘role2’: {‘can_read’, ‘can_edit’, ‘can_delete’}}”
    is_paused_upon_creation: bool | None = Field(
        default=None,
        description="Specifies if the dag is paused when created for the first time. If the dag exists already, this flag will be ignored.",
    )
    # jinja_environment_kwargs (dict | None) – additional configuration options to be passed to Jinja Environment for template rendering
    # render_template_as_native_obj (bool) – If True, uses a Jinja NativeEnvironment to render templates as native Python types. If False, a Jinja Environment is used to render templates as string values.
    tags: list[str] | None = Field(default=None, description="List of tags to help filtering DAGs in the UI. Nested tag lists are flattened.")
    # owner_links (dict[str, str] | None) – Dict of owners and their links, that will be clickable on the DAGs view UI. Can be used as an HTTP link (for example the link to your Slack channel), or a mailto link. e.g: {“dag_owner”: “https://airflow.apache.org/”}
    # auto_register (bool) – Automatically register this DAG when it is used in a with block
    # fail_stop (bool) – Fails currently running tasks when task in DAG fails. Warning: A fail stop dag can only have tasks with the default trigger rule (“all_success”). An exception will be thrown if any task in a fail stop dag has a non default trigger rule.
    dag_display_name: str | None = Field(default=None, description="The display name of the DAG which appears on the UI.")

    # Extras
    enabled: bool | None = Field(default=None, description="Whether the DAG is enabled")

    @field_validator("tags", mode="before")
    @classmethod
    def _validate_tags(cls, v):
        if not isinstance(v, Sequence) or isinstance(v, (str, bytes, bytearray)):
            return v
        tags = []
        for tag in v:
            if isinstance(tag, Sequence) and not isinstance(tag, (str, bytes, bytearray)):
                tags.extend(cls._validate_tags(tag))
            else:
                tags.append(tag)
        return tags

    @field_validator("params", mode="before")
    @classmethod
    def _validate_params(cls, v):
        # Automatically convert PydanticBaseModel to dict for params
        if isinstance(v, PydanticBaseModel) or (isinstance(v, type) and issubclass(v, PydanticBaseModel)):
            from .task import __all_task_fields__

            all_omit = __all_task_fields__ + __all_dag_fields__
            fields = v.__pydantic_fields__ if hasattr(v, "__pydantic_fields__") else v.__fields__
            # Naively convert to dict if it's a PydanticBaseModel
            if isinstance(v, PydanticBaseModel):
                new_v = {key: value for key, value in v.model_dump(exclude_unset=False, exclude=all_omit).items() if key in fields}
            else:
                new_v = {
                    key: (field.default if field.default is not PydanticUndefined else None) for key, field in fields.items() if key not in all_omit
                }

            for key, value in new_v.items():
                resolved_type = fields[key].annotation
                if hasattr(resolved_type, "__name__") and resolved_type.__name__ == "Optional":
                    # If the type is Optional, we need to extract the inner type
                    resolved_type = resolved_type.__args__[0]
                if hasattr(resolved_type, "__name__") and resolved_type.__name__ == "Annotated":
                    # If the type is Annotated, we need to extract the inner type
                    resolved_type = resolved_type.__args__[0]
                if hasattr(resolved_type, "__name__") and resolved_type.__name__ == "Literal":
                    # If the type is Literal, we need to extract the inner type
                    resolved_type = type(resolved_type.__args__[0])
                if (hasattr(resolved_type, "__name__") and resolved_type.__name__ == "Union") or isinstance(resolved_type, UnionType):
                    # Resolve to the first non-null type in the union
                    resolved_type = next((arg for arg in resolved_type.__args__ if arg is not type(None)), str)

                check_param_type = ParamType._resolve_type(resolved_type)
                if not check_param_type:
                    # Ignore, cannot be resolved
                    _log.info(f"Cannot resolve type for param '{key}' with type {resolved_type}. It will be set to 'null'.")
                    new_v[key] = None
                    continue

                if value is not None and not isinstance(value, (str, int, float, bool, list, dict)):
                    # TODO double check this
                    value = None
                param_type = ["null", check_param_type]
                new_v[key] = {
                    "value": value,
                    "type": param_type,
                    "title": key.replace("_", " ").title(),
                    "description": fields[key].description,
                }

            v = {k: v for k, v in new_v.items() if v is not None}
            # TODO: exclude none, but extract the type into airflow params
        return v

    @field_validator("default_view")
    @classmethod
    def _validate_default_view(cls, v):
        if _airflow_3():
            _log.warning("default_view is deprecated in Airflow 3")
            return None
        return v

    @field_validator("orientation")
    @classmethod
    def _validate_orientation(cls, v):
        if _airflow_3():
            _log.warning("orientation is deprecated in Airflow 3")
            return None
        return v


class Dag(DagArgs, DagRenderMixin, DagInstantiateMixin, validate_assignment=True):
    dag_id: str | None = Field(
        default=None, description="The id of the DAG; must consist exclusively of alphanumeric characters, dashes, dots and underscores (all ASCII)"
    )
    tasks: dict[str, SerializeAsAny[Task | TaskGroup]] | None = Field(default_factory=dict, description="List of tasks in the DAG")

    # TODO: Validate all task dependencies exist

    @model_validator(mode="before")
    @classmethod
    def _validate_model(cls, values):
        if "template" in values:
            template: DagArgs = values.pop("template")
            # Do field-by-field for larger types
            for key, value in template.model_dump(exclude_unset=True).items():
                if key not in values:
                    values[key] = value
                elif isinstance(value, dict):
                    # If the field is a BaseModel, we need to update it
                    # with the new values from the template
                    for subkey, subvalue in value.items():
                        if subkey not in values[key]:
                            values[key][subkey] = subvalue
        return values


__all_dag_fields__ = list(Dag.__pydantic_fields__.keys() if hasattr(Dag, "__pydantic_fields__") else Dag.__fields__.keys())

# Alias
DagModel = Dag
