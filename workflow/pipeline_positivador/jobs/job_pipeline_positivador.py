from dagster import job

from workflow.pipeline_positivador.ops.ops_pipeline_positivador import (
    get_files_s3_bronze_bs,
    get_files_s3_gold_sg,
    get_files_s3_silver_bs,
    get_files_s3_silver_sg,
    list_compared_files,
    transform_bronze_to_silver,
)
from workflow.shared.hooks import send_slack_failure_notification


@job(name="positivador", hooks={send_slack_failure_notification})
def positivador_job():
    # Bronze -> Silver
    objetos_bronze = get_files_s3_bronze_bs()
    objetos_silver = get_files_s3_silver_bs()
    diff_bs = list_compared_files(objetos_bronze, objetos_silver)
    silver_pronto = transform_bronze_to_silver(diff_bs)

    # Silver -> Gold
    objetos_silver_2 = get_files_s3_silver_sg(start=silver_pronto)
    objetos_gold = get_files_s3_gold_sg(start=silver_pronto)
    diff_sg = list_compared_files(objetos_silver_2, objetos_gold)
    # gold_pronto = transform_silver_to_gold_positivador(diff_sg)

    # # Gold -> Redshift
    # objetos_gold_2 = get_files_s3_gold_gr(start=gold_pronto)
    # objetos_redshift = get_objects_redshift_gr(start=gold_pronto)
    # diff_gr = list_compared_files_gr(objetos_gold_2, objetos_redshift)
    # transform_gold_to_redshift(diff_gr)
