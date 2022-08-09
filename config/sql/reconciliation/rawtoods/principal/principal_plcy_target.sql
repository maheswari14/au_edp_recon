Select count(*) as target_count from principal.plcy where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
