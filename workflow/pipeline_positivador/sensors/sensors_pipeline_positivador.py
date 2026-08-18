from datetime import datetime

from dagster import RunRequest, SkipReason, sensor

from workflow.pipeline_positivador.contracts import positivador as contract
from workflow.pipeline_positivador.jobs.job_pipeline_positivador import positivador_job
from workflow.pipeline_positivador.ops.ops_pipeline_positivador import (
    layer,
    layer_utils,
)


@sensor(job=positivador_job, minimum_interval_seconds=contract.SENSOR_INTERVAL_SECONDS)
def positivador_sensor(_context):
    df_bronze = layer.get_bronze_files()
    df_silver = layer.get_silver_files()
    diff = layer_utils.compare(df_bronze, df_silver)
    if diff.empty:
        yield SkipReason("Não há novos arquivos.")
    else:
        yield RunRequest(run_key=f"positivador_{datetime.now():%Y%m%d%H%M}")
