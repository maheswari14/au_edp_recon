Select count(*) as target_count from sam.owned where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
