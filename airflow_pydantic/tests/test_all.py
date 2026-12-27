def test_all():
    from airflow_pydantic import BaseModel, Dag, Task

    assert issubclass(Dag, BaseModel)
    assert issubclass(Task, BaseModel)


def test_reexports():
    from pkn import Dict, List

    from airflow_pydantic import Dict as ADict, List as AList

    assert Dict is ADict
    assert List is AList
