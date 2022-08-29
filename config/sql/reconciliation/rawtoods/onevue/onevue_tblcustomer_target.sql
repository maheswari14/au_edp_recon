Select count(*) as target_count from onevue.tblcustomer where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
