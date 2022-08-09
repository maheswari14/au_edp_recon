Select count(*) as target_count from principal.pepl where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
