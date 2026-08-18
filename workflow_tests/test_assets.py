from dagster import materialize

from workflow.assets import hello_workflow


def test_hello_workflow():
    result = materialize([hello_workflow])
    assert result.success
