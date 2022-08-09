Select count(*) as target_count from ros.person where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
