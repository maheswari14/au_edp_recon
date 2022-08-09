Select count(*) as target_count from ultracs.tranaccount where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
