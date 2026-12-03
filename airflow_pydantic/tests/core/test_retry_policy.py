from datetime import timedelta

import pytest
from pydantic import ValidationError

from airflow_pydantic import Dag, EmptyTask, RetryRule

policy = {
    "kind": "chain",
    "policies": [
        {"kind": "exception", "rules": [{"exception": "builtins.PermissionError", "action": "fail"}]},
        {
            "kind": "exception",
            "rules": [
                {
                    "exception": ["builtins.TimeoutError"],
                    "action": "reschedule",
                    "retry_delay": 15,
                    "max_reschedules": 2,
                    "reschedule_timeout": 90,
                },
            ],
        },
    ],
}


@pytest.mark.parametrize("bounds", [{}, {"max_reschedules": 0}, {"reschedule_timeout": 0}])
def test_reschedule_requires_a_positive_bound(bounds):
    with pytest.raises(ValidationError):
        RetryRule(exception="builtins.TimeoutError", action="reschedule", **bounds)


@pytest.mark.parametrize("construction", ["instantiate", "render"])
def test_retry_policy_on_task_and_dag_defaults(construction):
    sdk = pytest.importorskip("airflow.sdk")
    if not hasattr(sdk, "ChainRetryPolicy"):
        pytest.skip("Airflow 3.4 required")

    dag = Dag(
        dag_id="retry-models",
        schedule=None,
        default_args={"retry_policy": policy},
        tasks={"inherited": EmptyTask(), "explicit": EmptyTask(retry_policy=policy), "disabled": EmptyTask(retry_policy=None)},
    )
    assert dag.default_args is not None
    assert type(dag.default_args).model_validate_json(dag.default_args.model_dump_json(exclude_unset=True)) == dag.default_args
    if construction == "instantiate":
        native = dag.instantiate()
    else:
        namespace = {}
        exec(dag.render(format=False, airflow_major_version=3), namespace)
        native = namespace["dag"]

    assert native.get_task("disabled").retry_policy is None
    for task_id in ("inherited", "explicit"):
        native_policy = native.get_task(task_id).retry_policy
        assert native_policy.evaluate(PermissionError(), 1, 3).action == sdk.RetryAction.FAIL
        decision = native_policy.evaluate(TimeoutError(), 1, 3)
        assert decision.action == sdk.RetryAction.RESCHEDULE
        assert decision.retry_delay == timedelta(seconds=15)
        assert decision.max_reschedules == 2
        assert decision.reschedule_timeout == timedelta(seconds=90)
        assert native_policy.evaluate(ValueError(), 1, 3).action == sdk.RetryAction.DEFAULT


def test_retry_policy_rejects_rendering_for_airflow_2():
    task = EmptyTask(task_id="retry", retry_policy=policy)
    with pytest.raises(ValueError, match=r"require Airflow 3\.4"):
        task.render(airflow_major_version=2)


def test_retry_policy_on_older_airflow_3(monkeypatch):
    sdk = pytest.importorskip("airflow.sdk")
    monkeypatch.setattr(sdk, "ChainRetryPolicy", None, raising=False)
    for configured in (policy, policy["policies"][0]):
        task = EmptyTask.model_validate({"task_id": "retry", "retry_policy": configured})
        with pytest.raises(ValueError, match=r"require Airflow 3\.4"):
            task.instantiate_kwargs()

    task = EmptyTask(task_id="retry", retry_policy=None)
    assert "retry_policy" not in task.instantiate_kwargs()

    imports, _, source = task.render(airflow_major_version=3)
    namespace = {}
    exec("\n".join(imports), namespace)

    def operator(**kwargs):
        return kwargs

    # Emulate the older operator signature without passing through Airflow 3.4.
    namespace["EmptyOperator"] = operator
    assert eval(source, namespace) == {"task_id": "retry"}
