Select count(*) as target_count from whics.tw301 where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
