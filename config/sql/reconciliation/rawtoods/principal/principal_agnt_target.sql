Select count(*) as target_count from principal.agnt where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
