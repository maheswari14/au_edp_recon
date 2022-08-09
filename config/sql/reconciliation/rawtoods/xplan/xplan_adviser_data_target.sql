Select count(*) as target_count from xplan.adviser_data where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
