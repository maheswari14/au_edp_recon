import os
from datetime import timedelta

from airflow import DAG
from operators.ataccama_operator import AtaccamaOperator
from operators.ataccama_event_handler_wait_operator import AtaccamaEventHandlerOperator
from operators.end_workflow_operator import EndWorkflowOperator
# Custom operator for Glue & Lakeformation
from operators.glue_crawler_operator import GlueCrawlerOperator
from operators.lakeformation_access_operator import LakeFormationAccessOperator
from operators.s3move_files_to_date_partition import S3MoveFilesToDateOperator
# Custom operator for DMS
from operators.gluejob_operator import AwsGlueJobOperator
from operators.start_workflow_operator import StartWorkflowOperator
# Custom operators for start/end workflow
from airflow.utils.dates import days_ago
from common.notification import send_failure_notification
from operators.dependency_operator import DependencyOperator
from airflow.sensors.external_task import ExternalTaskSensor

# Environment specific settings
audit_db_secret = os.environ["AIRFLOW__CUSTOM__AUDIT_DB_SECRET"]
env = os.environ["AIRFLOW__CUSTOM__ENVIRONMENT"]

dag_name = 'reconciliation_icdb_to_memreg_delta'
# audit_db_secret = '/npe/postgres/npe-edp-cluster/controldb_{env}/controldb_{env}_writer'.format(env=env)

# Glue specific settings
glue_script_location = 's3://aug-edp-datapipeline-{env}/job/spark_run.py'.format(env=env)
glue_job_py_files = 's3://aug-edp-datapipeline-{env}/lib/core.zip'.format(env=env)
glue_job_arguments = '--use-postgres-driver true --user-jars-first true --extra-jars s3://aug-edp-datapipeline-{env}/lib/postgresql-42.2.11.jar --appname {appname} --configfile s3://aug-edp-datapipeline-{env}/config/spark/reconciliation/{layer}/{entity}/{entity}.yaml --s3_log_path s3://aug-edp-datapipeline-{env}/pipeline_logs --env {env} --override_default_failure_on_mismatch True'
glue_job_name = '{env}-aug-edp-reconciliation-in-vpc-subC'.format(env=env)
glue_pool_name = "glue_vpc_pool_subnetC"
#worker_type='G.1X'
worker_type='Standard'
number_of_workers=4
execution_timeout = timedelta(minutes=180)  # 3 hours

# Crawler task specific
s3_source_paths = ['s3://raw-zone-{env}/reconciliation'.format(env=env)]
gluerole = '{env}-mwaa-edp-execution-role'.format(env=env)
glue_target_database = [f'reconciliation_{env}']

default_args = {
    'owner': 'airflow',
    'business_owner': 'EDP team',
    'business_owner_email': 'edp_team@australianunity.com.au',
    'platform_owner': 'Project Guardian',
    'platform_owner_email': 'guardian_team@australianunity.com.au',
    'source_system_name': 'Reconciliation',
    'data_frequency': 'Daily',
    'depends_on_past': False,
    'start_date': days_ago(2),
    'email': ['guardian_support@australianunity.com.au'],
    'email_on_failure': False,
    'email_on_retry': False,
    'audit_db_secret': audit_db_secret,
    'log_level': 'ERROR',
    'log_s3_bucket': 'aug-edp-datapipeline-{env}'.format(env=env),
    'env': env
}

with DAG(
        dag_id=dag_name,
        default_args=default_args,
        description='{env} - Pipeline for the reconciliation of the icdb to member registry layer'.format(env=env.upper()),
        schedule_interval='00 12 * * *',  # setting up 12:00 pm UTC
        on_failure_callback=send_failure_notification,
        tags=['Guardian', 'Reconciliation']
) as dag:
    # Start workflow task
    start_workflow = StartWorkflowOperator(
        task_id='StartWorkflow'
    )

    # Wait - dependency on icdb load (09 dags)
    wait_recon_mdm_to_icdb = ExternalTaskSensor(
        task_id="WaitReconMdmtoIcdb",
        external_dag_id="reconciliation_mdm_to_icdb",
        external_task_id=None,
        execution_delta=timedelta(hours=2, minutes=00),
        check_existence=True,
        timeout=0
    )
    wait_recon_mdm_to_icdb_history = ExternalTaskSensor(
        task_id="WaitReconMdmtoIcdbHistory",
        external_dag_id="reconciliation_mdm_to_icdb_history",
        external_task_id=None,
        execution_delta=timedelta(hours=1, minutes=30),
        check_existence=True,
        timeout=60*60,
        poke_interval=60*20,
        mode='reschedule'
    )
    wait_rules_engine_mdm_delta = ExternalTaskSensor(
        task_id="WaitRulesEngineMDMDelta",
        external_dag_id="rules_engine_mdm_delta",
        external_task_id=None,
        execution_delta=timedelta(hours=10, minutes=00),
        check_existence=True,
        timeout=0
    )
    # Run glue tasks

    # entity: Member_register
    glue_member_register = AwsGlueJobOperator(
        task_id='glue_member_register',
        job_name=glue_job_name,
        glue_script_location=glue_script_location,
        glue_job_py_files=glue_job_py_files,
        source_system='s3',
        target_system='s3',
        partition_by_execution_date=True,
        execution_timeout=execution_timeout,
        capture_audit=True,
        pool=glue_pool_name,
        env=env,
        glue_job_arguments=glue_job_arguments.format(env=env, appname='icdbtomemreg_member_register', layer='icdbtomemreg',
                                                     entity='member_register'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )

    # Crawler task - run glue crawler
    crawler_task = GlueCrawlerOperator(
        task_id='GlueCrawlerReconciliation',
        glue_crawler_role=gluerole,
        glue_source_paths=s3_source_paths,
        source_system='s3',
        target_system='glue',
        glue_target_database=glue_target_database
    )

    # End workflow task
    end_workflow = EndWorkflowOperator(
        task_id='EndWorkflow'
    )
set_wait_tasks_without_retries = [wait_recon_mdm_to_icdb, wait_rules_engine_mdm_delta]
# Group recon tasks
icdbtomemreg_tasks = [glue_member_register]

set_wait_tasks_without_retries >> wait_recon_mdm_to_icdb_history >> start_workflow >> icdbtomemreg_tasks >> crawler_task
crawler_task >> end_workflow
