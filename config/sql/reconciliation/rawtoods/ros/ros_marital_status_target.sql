Select count(*) as target_count from ros.marital_status where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
