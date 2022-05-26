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

dag_name = 'reconciliation_source_to_raw_v2'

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
        description='{env} - Pipeline for the reconciliation of the source to raw layer'.format(env=env.upper()),
        # schedule_interval='0 17 * * *',  # setting up 5:00 PM UTC - 3:00 AM AEDT
        schedule_interval=None,
        tags=['Guardian', 'Reconciliation']
) as dag:

    # Start workflow task
    start_workflow = StartWorkflowOperator(
        task_id='StartWorkflow'
    )

    # Run glue tasks

    # entity: employee from ec
    glue_ec_employee = AwsGlueJobOperator(
        task_id='glue_ec_employee',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ec_employee', layer='sourcetoraw',
                                                     entity='employee', sublayer='ec'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: address from peoplepoint
    glue_peoplepoint_address = AwsGlueJobOperator(
        task_id='glue_peoplepoint_address',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_address', layer='sourcetoraw',
                                                     entity='address', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: addresscountryregion from peoplepoint
    glue_peoplepoint_addresscountryregion = AwsGlueJobOperator(
        task_id='glue_peoplepoint_addresscountryregion',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_addresscountryregion', layer='sourcetoraw',
                                                     entity='addresscountryregion', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: custtable from peoplepoint
    glue_peoplepoint_custtable = AwsGlueJobOperator(
        task_id='glue_peoplepoint_custtable',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_custtable', layer='sourcetoraw',
                                                     entity='custtable', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: dirpartyaddressrelationshi1066 from peoplepoint
    glue_peoplepoint_dirpartyaddressrelationshi1066 = AwsGlueJobOperator(
        task_id='glue_peoplepoint_dirpartyaddressrelationshi1066',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_dirpartyaddressrelationshi1066', layer='sourcetoraw',
                                                     entity='dirpartyaddressrelationshi1066', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: dirpartyaddressrelationship from peoplepoint
    glue_peoplepoint_dirpartyaddressrelationship = AwsGlueJobOperator(
        task_id='glue_peoplepoint_dirpartyaddressrelationship',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_dirpartyaddressrelationship', layer='sourcetoraw',
                                                     entity='dirpartyaddressrelationship', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: ecl_acmaccommodationhistory from peoplepoint
    glue_peoplepoint_ecl_acmaccommodationhistory = AwsGlueJobOperator(
        task_id='glue_peoplepoint_ecl_acmaccommodationhistory',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_ecl_acmaccommodationhistory', layer='sourcetoraw',
                                                     entity='ecl_acmaccommodationhistory', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: ecl_acmfacilitytable from peoplepoint
    glue_peoplepoint_ecl_acmfacilitytable = AwsGlueJobOperator(
        task_id='glue_peoplepoint_ecl_acmfacilitytable',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_ecl_acmfacilitytable', layer='sourcetoraw',
                                                     entity='ecl_acmfacilitytable', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: ecl_acmfacilitytype from peoplepoint
    glue_peoplepoint_ecl_acmfacilitytype = AwsGlueJobOperator(
        task_id='glue_peoplepoint_ecl_acmfacilitytype',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_ecl_acmfacilitytype', layer='sourcetoraw',
                                                     entity='ecl_acmfacilitytype', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: ecl_acmresidenttype from peoplepoint
    glue_peoplepoint_ecl_acmresidenttype = AwsGlueJobOperator(
        task_id='glue_peoplepoint_ecl_acmresidenttype',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_ecl_acmresidenttype', layer='sourcetoraw',
                                                     entity='ecl_acmresidenttype', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: pptrmrvdirpersonpartydetail from peoplepoint
    glue_peoplepoint_pptrmrvdirpersonpartydetail = AwsGlueJobOperator(
        task_id='glue_peoplepoint_pptrmrvdirpersonpartydetail',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_peoplepoint_pptrmrvdirpersonpartydetail', layer='sourcetoraw',
                                                     entity='pptrmrvdirpersonpartydetail', sublayer='peoplepoint'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: address from ros
    glue_ros_address = AwsGlueJobOperator(
        task_id='glue_ros_address',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ros_address', layer='sourcetoraw',
                                                     entity='address', sublayer='ros'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: person from ros
    glue_ros_person = AwsGlueJobOperator(
        task_id='glue_ros_person',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ros_person', layer='sourcetoraw',
                                                     entity='person', sublayer='ros'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: product_holding_fo_pharmacy from ros
    glue_ros_product_holding_fo_pharmacy = AwsGlueJobOperator(
        task_id='glue_ros_product_holding_fo_pharmacy',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ros_product_holding_fo_pharmacy', layer='sourcetoraw',
                                                     entity='product_holding_fo_pharmacy', sublayer='ros'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: coverage_type from ros
    glue_ros_coverage_type = AwsGlueJobOperator(
        task_id='glue_ros_coverage_type',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ros_coverage_type', layer='sourcetoraw',
                                                     entity='coverage_type', sublayer='ros'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: salutation from ros
    glue_ros_salutation = AwsGlueJobOperator(
        task_id='glue_ros_salutation',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ros_salutation', layer='sourcetoraw',
                                                     entity='salutation', sublayer='ros'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: marital_status from ros
    glue_ros_marital_status = AwsGlueJobOperator(
        task_id='glue_ros_marital_status',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ros_marital_status', layer='sourcetoraw',
                                                     entity='marital_status', sublayer='ros'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: coverage from ros
    glue_ros_coverage = AwsGlueJobOperator(
        task_id='glue_ros_coverage',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ros_coverage', layer='sourcetoraw',
                                                     entity='coverage', sublayer='ros'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: product_holding_fo from ros
    glue_ros_product_holding_fo = AwsGlueJobOperator(
        task_id='glue_ros_product_holding_fo',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ros_product_holding_fo', layer='sourcetoraw',
                                                     entity='product_holding_fo', sublayer='ros'
                                                     ),
        worker_type=worker_type,
        number_of_workers=number_of_workers
    )
    # entity: deceased_source from ros
    glue_ros_deceased_source_fo = AwsGlueJobOperator(
        task_id='glue_ros_deceased_source_fo',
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
        glue_job_arguments=glue_job_arguments.format(env=env, appname='sourcetoraw_ros_deceased_source', layer='sourcetoraw',
                                                     entity='deceased_source', sublayer='ros'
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

# Recon tasks by source system
ec_tasks = [glue_ec_employee]
peoplepoint_tasks =  [glue_peoplepoint_address, glue_peoplepoint_addresscountryregion, glue_peoplepoint_custtable, glue_peoplepoint_dirpartyaddressrelationshi1066,
                  glue_peoplepoint_dirpartyaddressrelationship, glue_peoplepoint_ecl_acmaccommodationhistory, glue_peoplepoint_ecl_acmfacilitytable, glue_peoplepoint_ecl_acmfacilitytype,
                  glue_peoplepoint_ecl_acmresidenttype, glue_peoplepoint_pptrmrvdirpersonpartydetail]
ros_tasks = [glue_ros_address, glue_ros_person, glue_ros_product_holding_fo_pharmacy, glue_ros_coverage_type, glue_ros_salutation, glue_ros_marital_status, glue_ros_coverage,
                  glue_ros_product_holding_fo, glue_ros_deceased_source_fo]

# Recon workflow
start_workflow >> ec_tasks >> crawler_task >> end_workflow
start_workflow >> peoplepoint_tasks >> crawler_task >> end_workflow
start_workflow >> ros_tasks >> crawler_task >> end_workflow