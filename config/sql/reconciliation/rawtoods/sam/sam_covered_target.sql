Select count(*) as target_count from sam.covered where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
