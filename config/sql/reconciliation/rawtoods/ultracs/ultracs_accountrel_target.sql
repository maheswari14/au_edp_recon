Select count(*) as target_count from ultracs.accountrel where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
