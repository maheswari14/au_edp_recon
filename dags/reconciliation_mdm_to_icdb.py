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
from airflow.sensors.s3_key_sensor import S3KeySensor
from airflow.utils.dates import days_ago
from common.notification import send_failure_notification
from operators.dependency_operator import DependencyOperator

# Environment specific settings
audit_db_secret = os.environ["AIRFLOW__CUSTOM__AUDIT_DB_SECRET"]
env = os.environ["AIRFLOW__CUSTOM__ENVIRONMENT"]

dag_name = 'reconciliation_mdm_to_icdb'
# audit_db_secret = '/npe/postgres/npe-edp-cluster/controldb_{env}/controldb_{env}_writer'.format(env=env)

# Glue specific settings
glue_script_location = 's3://aug-edp-datapipeline-{env}/job/spark_run.py'.format(env=env)
glue_job_py_files = 's3://aug-edp-datapipeline-{env}/lib/core.zip'.format(env=env)
glue_job_arguments = '--use-postgres-driver true --user-jars-first true --extra-jars s3://aug-edp-datapipeline-{env}/lib/postgresql-42.2.11.jar --appname {appname} --configfile s3://aug-edp-datapipeline-{env}/config/spark/reconciliation/{layer}/{sublayer}/{entity}/{entity}.yaml --s3_log_path s3://aug-edp-datapipeline-{env}/pipeline_logs --env {env} --override_default_failure_on_mismatch True'
glue_job_name = '{env}-aug-edp-dataingestion-in-vpc-subA'.format(env=env)
glue_pool_name = "glue_vpc_pool_subnetA"
#worker_type='G.1X'
worker_type='Standard'
number_of_workers=4
execution_timeout = timedelta(minutes=180)  # 3 hours
run_history = True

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
        description='{env} - Pipeline for the reconciliation of the mdm to icdb layer'.format(env=env.upper()),
        # schedule_interval='0 17 * * *',  # setting up 5:00 PM UTC - 3:00 AM AEDT
        schedule_interval=None,
        tags=['Guardian', 'Reconciliation']
) as dag:
    # Start workflow task
    start_workflow = StartWorkflowOperator(
        task_id='StartWorkflow'
    )

    # Run glue tasks

    # entity: participant
    glue_participant = AwsGlueJobOperator(
        task_id='glue_participant',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_participant', layer='mdmtoicdb',
                                                     entity='participant'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: contact
    glue_contact = AwsGlueJobOperator(
        task_id='glue_contact',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_contact', layer='mdmtoicdb',
                                                     entity='contact'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: address
    glue_address = AwsGlueJobOperator(
        task_id='glue_address',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_address', layer='mdmtoicdb',
                                                     entity='address'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: product_policy
    glue_product_policy = AwsGlueJobOperator(
        task_id='glue_product_policy',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_product_policy', layer='mdmtoicdb',
                                                     entity='product_policy'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: role_product_policy
    glue_role_product_policy = AwsGlueJobOperator(
        task_id='glue_role_product_policy',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_role_product_policy', layer='mdmtoicdb',
                                                     entity='role_product_policy'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: service
    glue_service = AwsGlueJobOperator(
        task_id='glue_service',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_service', layer='mdmtoicdb',
                                                     entity='service'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: role_service
    glue_role_service = AwsGlueJobOperator(
        task_id='glue_role_service',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_role_service', layer='mdmtoicdb',
                                                     entity='role_service'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: employment
    glue_employment = AwsGlueJobOperator(
        task_id='glue_employment',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='mdmtoicdb_employment', layer='mdmtoicdb',
                                                     entity='employment'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
 
    # history
    if run_history:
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

# Group recon tasks
mdmtoicdb_tasks = [glue_participant, glue_contact, glue_address, glue_product_policy,
                  glue_role_product_policy, glue_service, glue_role_service, glue_employment]
if run_history:
    mdmtoicdb_history_tasks = [glue_participant_history, glue_contact_history, glue_address_history, glue_product_policy_history,
                              glue_role_product_policy_history, glue_service_history, glue_role_service_history, glue_employment_history]


start_workflow >> mdmtoicdb_tasks >> crawler_task
if run_history:
    start_workflow >> mdmtoicdb_history_tasks >> crawler_task
crawler_task >> end_workflow