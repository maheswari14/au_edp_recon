Select count(*) as target_count from whics.tw202 where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
