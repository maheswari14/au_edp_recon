Select count(*) as target_count from xplan.adviser_address where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
