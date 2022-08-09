Select count(*) as target_count from ros.address where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
