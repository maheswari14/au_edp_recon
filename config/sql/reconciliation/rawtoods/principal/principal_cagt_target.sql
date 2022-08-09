Select count(*) as target_count from principal.cagt where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
