Select count(*) as target_count from ultracs.clientcontact where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
