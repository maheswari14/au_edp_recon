Select count(*) as target_count from ultracs.rels where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
