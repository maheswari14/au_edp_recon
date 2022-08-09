Select count(*) as target_count from ros.deceased_source where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
