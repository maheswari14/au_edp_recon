Select count(*) as target_count from ros.coverage_type where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
