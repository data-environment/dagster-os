from dagster import Definitions

from workflow.pipeline_positivador import positivador_job, positivador_sensor

defs = Definitions(
    jobs=[positivador_job],
    sensors=[positivador_sensor],
)
