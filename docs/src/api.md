# API reference

This reference is generated from public model signatures and docstrings.

## Core models

```{eval-rst}
.. automodule:: airflow_pydantic.core.base
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.core.dag
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.core.task
   :members:
   :undoc-members:
```

### Task groups and loops

`TaskGroup` appears in `Dag.tasks` and can contain tasks and nested groups.
Its `task_id` defaults to its dictionary key. Dependencies resolve within
the containing task dictionary, using the key before an explicit task ID.
Plain groups are supported on Airflow 2
and 3.

`TaskLoop` accepts a positive `max_iterations` and an optional import path
to a synchronous `until` callable. It creates an Airflow 3.4 loop with
one terminal body task and a downstream gate.

### Retry policies

`retry_policy` accepts an `ExceptionRetryPolicy` (`kind: exception`) or
a `ChainRetryPolicy` (`kind: chain`). Rules match dotted exception class
paths. A chain evaluates its policies in order and uses the first decision
other than `default`. Delay and timeout fields accept seconds or timedeltas.

## Operators

```{eval-rst}
.. automodule:: airflow_pydantic.operators.bash
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.datetime
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.email
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.empty
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.external_task
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.hitl
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.latest_only
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.python
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.smooth
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.ssh
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.trigger
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.operators.weekday
   :members:
   :undoc-members:
```

## Sensors

```{eval-rst}
.. automodule:: airflow_pydantic.sensors.base
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.sensors.bash
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.sensors.datetime
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.sensors.external_task
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.sensors.filesystem
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.sensors.python
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.sensors.time
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.sensors.timedelta
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.sensors.weekday
   :members:
   :undoc-members:
```

## Scheduling and runtime utilities

```{eval-rst}
.. automodule:: airflow_pydantic.utils.schedule
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.timetables
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.param
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.pool
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.variable
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.ssh_hook
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.bash
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.common
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.env
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.path
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.relativedelta
   :members:
   :undoc-members:
```

## Host and balancer models

`Host.ssh_hook_args` stores keyword arguments for `SSHHook`, such as `port`,
`conn_timeout`, and `keepalive_interval`. It defaults to an empty dictionary.
Values must be JSON-serializable scalars, lists, or dictionaries. Nested Hydra
containers are normalized to Python lists and dictionaries.
Arguments derived from the host's name and credentials override stored arguments;
arguments supplied to `Host.hook()` override both. `Host.override()` and model
serialization preserve stored arguments. Provider-specific arguments are validated
by `SSHHook` when the hook is constructed.

Hosts selected for a single mapped SSH task must share credentials and
`ssh_hook_args`; only the remote host varies across mapped instances.

`Host.downtime` lists `Downtime` windows. `BalancerConfiguration.downtime` maps
tag patterns to windows and merges them into each matching host during
validation. A cron window starts at each fire time in `timezone` and lasts
`duration`; cron expressions support `#` (nth weekday) and `L`. A days window
runs from `start` to `end` local time on each listed weekday and ends the next
day when `end` is earlier than `start`. Windows include their start and exclude
their end.

```{eval-rst}
.. automodule:: airflow_pydantic.utils.host
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.utils.downtime
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.extras.balancer.host
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.extras.balancer.port
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.extras.balancer.query
   :members:
   :undoc-members:
```

## Common extensions

```{eval-rst}
.. automodule:: airflow_pydantic.extras.common.airflow_functions
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.extras.common.clean
   :members:
   :undoc-members:

.. automodule:: airflow_pydantic.extras.common.operators
   :members:
   :undoc-members:
```
