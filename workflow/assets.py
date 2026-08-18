from dagster import asset


@asset
def hello_workflow() -> str:
    return "hello from workflow"
