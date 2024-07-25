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

dag_name = 'reconciliation_raw_to_ods'
############################################################################################################
# This dag can be run backdated using a run configuration from airflow                                     #
# # Default is current date                                                                                #
# # To run back dated below configuration needs to be passed in airflow - Trigger DAG w/Config             #
# {"workflow_execution_dt" : "2022-01-09T07:10:00"}                                                        #
# ##########################################################################################################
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
    'log_level': 'INFO',
    'log_s3_bucket': 'aug-edp-datapipeline-{env}'.format(env=env),
    'env': env,
    'on_failure_callback': send_failure_notification
}

with DAG(
        dag_id=dag_name,
        default_args=default_args,
        description='{env} - Pipeline for the reconciliation of the raw to ODS layer'.format(env=env.upper()),
        schedule_interval='30 0 * * *',  # setting up 12:30 AM UTC
        # schedule_interval=None,
        tags=['Guardian', 'Reconciliation']
) as dag:

    # Start workflow task
    start_workflow = StartWorkflowOperator(
        task_id='StartWorkflow'
    )
    # Wait - dependency on icdb load (09 dags)
    wait_recon_src_to_raw = ExternalTaskSensor(
        task_id="WaitReconSrctoRaw",
        external_dag_id="reconciliation_source_to_raw",
        external_task_id=None,
        execution_delta=timedelta(hours=0, minutes=30),
        check_existence=True,
        timeout=60*15,
        poke_interval=60*5,
        mode='reschedule'
    )
    # Run glue tasks

    # source system: ec
    glue_ec_all_entities = AwsGlueJobOperator(
        task_id='glue_ec_all_entities',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_ec_all_entities', layer='rawtoods',
                                                     entity='ec'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # source system: peoplepoint
    glue_peoplepoint_all_entities = AwsGlueJobOperator(
        task_id='glue_peoplepoint_all_entities',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_peoplepoint_all_entities', layer='rawtoods',
                                                     entity='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # source_system:ros
    glue_ros_all_entities = AwsGlueJobOperator(
       task_id='glue_ros_all_entities',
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
       glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_ros_all_entities', layer='rawtoods',
                                                    entity='ros'
                                                    ),
       worker_type=worker_type,
       number_of_workers=number_of_workers
    )
    # source_system:principal
    glue_principal_all_entities = AwsGlueJobOperator(
       task_id='glue_principal_all_entities',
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
       glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_principal_all_entities', layer='rawtoods',
                                                    entity='principal'
                                                    ),
       worker_type=worker_type,
       number_of_workers=number_of_workers
    )

    #source_system: onevue
    glue_onevue_all_entities = AwsGlueJobOperator(
       task_id='glue_onevue_all_entities',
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
       glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_onevue_all_entities', layer='rawtoods',
                                                    entity='onevue'
                                                    ),
       worker_type=worker_type,
       number_of_workers=number_of_workers
    )

    #source_system: sam
    glue_sam_all_entities = AwsGlueJobOperator(
       task_id='glue_sam_all_entities',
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
       glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_sam_all_entities', layer='rawtoods',
                                                    entity='sam'
                                                    ),
       worker_type=worker_type,
       number_of_workers=number_of_workers
    )
    # source_system: ultracs
    glue_ultracs_all_entities = AwsGlueJobOperator(
        task_id='glue_ultracs_all_entities',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_ultracs_all_entities', layer='rawtoods',
                                                     entity='ultracs'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # source_system: whics
    glue_whics_all_entities = AwsGlueJobOperator(
       task_id='glue_whics_all_entities',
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
       glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_whics_all_entities', layer='rawtoods',
                                                    entity='whics'
                                                    ),
       worker_type=worker_type,
       number_of_workers=number_of_workers
    )

    #source_system: xplan
    glue_xplan_all_entities = AwsGlueJobOperator(
       task_id='glue_xplan_all_entities',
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
       glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_xplan_all_entities', layer='rawtoods',
                                                    entity='xplan'
                                                    ),
       worker_type=worker_type,
       number_of_workers=number_of_workers
    )

    #source_system: procura
    glue_procura_all_entities = AwsGlueJobOperator(
       task_id='glue_procura_all_entities',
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
       glue_job_arguments=glue_job_arguments.format(env=env, appname='rawtoods_procura_all_entities', layer='rawtoods',
                                                    entity='procura'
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
set_wait_tasks = [wait_recon_src_to_raw]

# Recon workflow
wait_recon_src_to_raw >> start_workflow >> glue_ultracs_all_entities >> crawler_task >> end_workflow
wait_recon_src_to_raw >> start_workflow >> glue_whics_all_entities >> crawler_task >> end_workflow
wait_recon_src_to_raw >> start_workflow >> glue_xplan_all_entities >> crawler_task >> end_workflow
wait_recon_src_to_raw >> start_workflow >> glue_sam_all_entities >> crawler_task >> end_workflow
wait_recon_src_to_raw >> start_workflow >> glue_onevue_all_entities >> crawler_task >> end_workflow
wait_recon_src_to_raw >> start_workflow >> glue_procura_all_entities >> crawler_task >> end_workflow
wait_recon_src_to_raw >> start_workflow >> glue_ec_all_entities >> crawler_task >> end_workflow
wait_recon_src_to_raw >> start_workflow >> glue_peoplepoint_all_entities >> crawler_task >> end_workflow
wait_recon_src_to_raw >> start_workflow >> glue_ros_all_entities >> crawler_task >> end_workflow
wait_recon_src_to_raw >> start_workflow >> glue_principal_all_entities >> crawler_task >> end_workflow
