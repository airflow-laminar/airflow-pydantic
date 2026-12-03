import pytest
from pydantic import ValidationError

from airflow_pydantic import Dag, EmptyTask, PythonTask, TaskGroup, TaskLoop


def increment(*, loop):
    return (loop.previous or 0) + 1


def reached_target(*, loop):
    return loop.result >= 2


@pytest.mark.parametrize("construction", ["instantiate", "render"])
def test_group_dependencies_use_group_endpoints(construction):
    airflow = pytest.importorskip("airflow")
    model = Dag(
        dag_id="group-dependencies",
        schedule=None,
        tasks={
            "begin": EmptyTask(task_id="before"),
            "group": TaskGroup(
                task_id="batch",
                dependencies="begin",
                tasks={
                    "first": EmptyTask(),
                    "nested": TaskGroup(tasks={"last": EmptyTask()}, dependencies="first"),
                },
            ),
            "end": EmptyTask(dependencies=["group"]),
        },
    )
    if construction == "instantiate":
        dag = model.instantiate()
    else:
        namespace = {}
        exec(model.render(format=False, airflow_major_version=int(airflow.__version__.split(".")[0])), namespace)
        dag = namespace["dag"]
    assert dag.get_task("batch.first").upstream_task_ids == {"before"}
    assert dag.get_task("batch.nested.last").upstream_task_ids == {"batch.first"}
    assert dag.get_task("end").upstream_task_ids == {"batch.nested.last"}


@pytest.mark.parametrize("until", [None, reached_target])
@pytest.mark.parametrize("construction", ["instantiate", "render"])
def test_loop_bindings_use_native_gate(construction, until):
    sdk = pytest.importorskip("airflow.sdk")
    if not hasattr(sdk, "LoopDecision"):
        pytest.skip("Airflow 3.4 required")
    model = Dag(
        dag_id="bounded-loop",
        schedule=None,
        tasks={
            "repeat": TaskGroup(tasks={"increment": PythonTask(python_callable=increment)}, loop=TaskLoop(max_iterations=3, until=until)),
            "done": EmptyTask(dependencies=["repeat"]),
        },
    )
    if construction == "instantiate":
        dag = model.instantiate()
    else:
        namespace = {}
        exec(model.render(format=False, airflow_major_version=3), namespace)
        dag = namespace["dag"]
    group = dag.task_group.children["repeat"]
    assert group.max_iterations == 3
    assert group.terminal_task_id == "repeat.increment"
    assert group.gate_task_id == ("repeat.reached_target" if until else "repeat.__loop_gate")
    assert dag.get_task(group.gate_task_id).upstream_task_ids == {"repeat.increment"}
    assert dag.get_task("done").upstream_task_ids == {group.gate_task_id}


def test_loop_rejects_older_render_target():
    model = Dag(
        dag_id="bounded-loop",
        tasks={"repeat": TaskGroup(tasks={"step": EmptyTask()}, loop={"max_iterations": 2})},
    )
    with pytest.raises(ValueError, match=r"Task loops require Airflow 3\.4"):
        model.render(format=False, airflow_major_version=2)


@pytest.mark.parametrize("iterations", [0, -1, True])
def test_loop_requires_positive_iteration_limit(iterations):
    with pytest.raises(ValidationError):
        TaskLoop(max_iterations=iterations)


def test_rendered_group_bindings_do_not_shadow_siblings():
    airflow = pytest.importorskip("airflow")
    model = Dag(
        dag_id="binding-collision",
        schedule=None,
        tasks={
            "task_group": EmptyTask(),
            "batch": TaskGroup(tasks={"work": EmptyTask()}, dependencies="task_group"),
            "_group_batch": EmptyTask(),
            "after": EmptyTask(dependencies=["batch"]),
        },
    )
    namespace = {}
    exec(model.render(format=False, airflow_major_version=int(airflow.__version__.split(".")[0])), namespace)
    dag = namespace["dag"]
    assert dag.get_task("batch.work").upstream_task_ids == {"task_group"}
    assert dag.get_task("after").upstream_task_ids == {"batch.work"}


@pytest.mark.parametrize("construction", ["instantiate", "render"])
def test_dependency_prefers_task_key_over_explicit_id(construction):
    airflow = pytest.importorskip("airflow")
    model = Dag(
        dag_id="dependency-key-precedence",
        schedule=None,
        tasks={
            "a": EmptyTask(task_id="b"),
            "b": EmptyTask(task_id="c"),
            "after": EmptyTask(dependencies=["b"]),
        },
    )
    if construction == "instantiate":
        dag = model.instantiate()
    else:
        namespace = {}
        exec(model.render(format=False, airflow_major_version=int(airflow.__version__.split(".")[0])), namespace)
        dag = namespace["dag"]
    assert dag.get_task("after").upstream_task_ids == {"c"}


@pytest.mark.parametrize("construction", ["instantiate", "render"])
def test_dependency_outside_group_reports_missing_task(construction):
    pytest.importorskip("airflow")
    model = Dag(
        dag_id="cross-scope-dependency",
        tasks={"before": EmptyTask(), "batch": TaskGroup(tasks={"work": EmptyTask(dependencies=["before"])})},
    )
    construct = model.instantiate if construction == "instantiate" else model.render
    with pytest.raises(ValueError, match="Task Dependency not found for task work: before"):
        construct()
