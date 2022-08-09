Select count(*) as target_count from sam.policy where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
