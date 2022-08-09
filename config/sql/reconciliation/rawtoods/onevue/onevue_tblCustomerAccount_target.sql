Select count(*) as target_count from onevue.tblcustomeraccount where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
