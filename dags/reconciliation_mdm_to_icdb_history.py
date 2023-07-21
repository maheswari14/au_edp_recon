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

dag_name = 'reconciliation_mdm_to_icdb_history'
# audit_db_secret = '/npe/postgres/npe-edp-cluster/controldb_{env}/controldb_{env}_writer'.format(env=env)

# Glue specific settings
glue_script_location = 's3://aug-edp-datapipeline-{env}/job/spark_run.py'.format(env=env)
glue_job_py_files = 's3://aug-edp-datapipeline-{env}/lib/core.zip'.format(env=env)
glue_job_arguments = '--use-postgres-driver true --user-jars-first true --extra-jars s3://aug-edp-datapipeline-{env}/lib/postgresql-42.2.11.jar --appname {appname} --configfile s3://aug-edp-datapipeline-{env}/config/spark/reconciliation/{layer}/{entity}/{entity}.yaml --s3_log_path s3://aug-edp-datapipeline-{env}/pipeline_logs --env {env} --override_default_failure_on_mismatch True'
glue_job_name = '{env}-aug-edp-dataingestion-in-vpc-subA'.format(env=env)
glue_pool_name = "glue_vpc_pool_subnetA"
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
    'log_level': 'INFO',
    'log_s3_bucket': 'aug-edp-datapipeline-{env}'.format(env=env),
    'env': env,
    'on_failure_callback': send_failure_notification
}

with DAG(
        dag_id=dag_name,
        default_args=default_args,
        description='{env} - Pipeline for the reconciliation of history entities of the mdm to icdb layer'.format(env=env.upper()),
        schedule_interval='30 10 * * *',  # setting up 10:30 AM UTC
        # schedule_interval=None,
        tags=['Guardian', 'Reconciliation']
) as dag:
    # Start workflow task
    start_workflow = StartWorkflowOperator(
        task_id='StartWorkflow'
    )
    # Wait - dependency on icdb load (09 dags)
    wait_recon_ods_to_mdm = ExternalTaskSensor(
        task_id="WaitReconODStoMdm",
        external_dag_id="reconciliation_ods_to_mdm",
        external_task_id=None,
        execution_delta=timedelta(hours=10, minutes=0),
        check_existence=True
    )

    # Run glue tasks

    # entity: participant_history
    glue_participant_history = AwsGlueJobOperator(
        task_id='glue_participant_history',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_participant_history', layer='mdmtoicdb',
                                                     entity='participant_history'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: contact_history
    glue_contact_history = AwsGlueJobOperator(
        task_id='glue_contact_history',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_contact_history', layer='mdmtoicdb',
                                                     entity='contact_history'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: address_history
    glue_address_history = AwsGlueJobOperator(
        task_id='glue_address_history',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_address_history', layer='mdmtoicdb',
                                                     entity='address_history'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: product_policy_history
    glue_product_policy_history = AwsGlueJobOperator(
        task_id='glue_product_policy_history',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_product_policy_history', layer='mdmtoicdb',
                                                     entity='product_policy_history'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: role_product_policy_history
    glue_role_product_policy_history = AwsGlueJobOperator(
        task_id='glue_role_product_policy_history',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_role_product_policy_history', layer='mdmtoicdb',
                                                     entity='role_product_policy_history'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: service_history
    glue_service_history = AwsGlueJobOperator(
        task_id='glue_service_history',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_service_history', layer='mdmtoicdb',
                                                     entity='service_history'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: role_service_history
    glue_role_service_history = AwsGlueJobOperator(
        task_id='glue_role_service_history',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_role_service_history', layer='mdmtoicdb',
                                                     entity='role_service_history'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: employment_history
    glue_employment_history = AwsGlueJobOperator(
        task_id='glue_employment_history',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_employment_history', layer='mdmtoicdb',
                                                     entity='employment_history'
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

set_wait_tasks = [wait_recon_ods_to_mdm]

# Group recon tasks
mdmtoicdb_history_tasks = [glue_participant_history, glue_contact_history, glue_address_history, glue_product_policy_history,
                          glue_role_product_policy_history, glue_service_history, glue_role_service_history, glue_employment_history]

set_wait_tasks >> start_workflow >> mdmtoicdb_history_tasks >> crawler_task

crawler_task >> end_workflow