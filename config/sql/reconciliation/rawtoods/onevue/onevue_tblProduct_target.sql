Select count(*) as target_count from onevue.tblproduct where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
