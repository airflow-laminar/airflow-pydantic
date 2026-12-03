from datetime import timedelta
from typing import Annotated, Any, Literal, Self

from pydantic import ConfigDict, Field, PositiveInt, model_validator

from ..migration import _airflow_3
from .base import BaseModel

__all__ = ("ChainRetryPolicy", "ExceptionRetryPolicy", "RetryPolicy", "RetryRule")

RetryAction = Literal["default", "retry", "fail", "reschedule"]
ExceptionPath = Annotated[str, Field(pattern=r"^[\w]+(?:\.[\w]+)+$")]


def _supports_retry_policy() -> bool:
    if _airflow_3():
        from airflow import sdk

        return getattr(sdk, "ChainRetryPolicy", None) is not None
    return False


class RetryRule(BaseModel):
    model_config = ConfigDict(extra="forbid")

    exception: ExceptionPath | list[ExceptionPath] = Field(description="Dotted import paths of exception classes")
    action: RetryAction = "retry"
    retry_delay: timedelta | None = Field(default=None, ge=timedelta(0))
    reason: str | None = None
    match_subclasses: bool = True
    max_reschedules: PositiveInt | None = None
    reschedule_timeout: timedelta | None = Field(default=None, gt=timedelta(0))

    @model_validator(mode="after")
    def _validate_bounds(self) -> Self:
        bounded = self.max_reschedules is not None or self.reschedule_timeout is not None
        if self.action == "reschedule" and not bounded:
            raise ValueError("A reschedule rule requires max_reschedules or reschedule_timeout")
        if self.action != "reschedule" and bounded:
            raise ValueError("Reschedule bounds require action='reschedule'")
        return self


class ExceptionRetryPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["exception"]
    rules: list[RetryRule]
    default: Literal["default", "retry", "fail"] = "default"

    def instantiate(self):
        if not _supports_retry_policy():
            raise ValueError("Retry policies require Airflow 3.4")
        from airflow.sdk import ExceptionRetryPolicy as AirflowExceptionRetryPolicy, RetryAction as AirflowRetryAction, RetryRule as AirflowRetryRule

        rules = []
        for rule in self.rules:
            kwargs: dict[str, Any] = rule.model_dump(exclude_none=True)
            kwargs["action"] = AirflowRetryAction(rule.action)
            rules.append(AirflowRetryRule(**kwargs))
        return AirflowExceptionRetryPolicy(rules=rules, default=AirflowRetryAction(self.default))


class ChainRetryPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["chain"]
    policies: list["RetryPolicy"] = Field(min_length=1)

    def instantiate(self):
        if not _supports_retry_policy():
            raise ValueError("Retry policies require Airflow 3.4")
        from airflow.sdk import ChainRetryPolicy as AirflowChainRetryPolicy

        return AirflowChainRetryPolicy([policy.instantiate() for policy in self.policies])


RetryPolicy = Annotated[ExceptionRetryPolicy | ChainRetryPolicy, Field(discriminator="kind")]
ChainRetryPolicy.model_rebuild()
