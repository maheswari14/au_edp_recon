Select count(*) as target_count from onevue.tblamlcustomer where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
