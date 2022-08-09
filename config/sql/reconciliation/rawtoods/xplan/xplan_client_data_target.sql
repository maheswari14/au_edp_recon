Select count(*) as target_count from xplan.client_data where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
