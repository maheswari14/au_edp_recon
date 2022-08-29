Select count(*) as target_count from onevue.tblaccount where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
