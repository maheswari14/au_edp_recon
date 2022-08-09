Select count(*) as target_count from ros.salutation where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
