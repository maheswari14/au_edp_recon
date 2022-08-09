Select count(*) as target_count from principal.cntl where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
