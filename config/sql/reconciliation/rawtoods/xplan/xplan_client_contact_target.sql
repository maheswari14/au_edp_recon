Select count(*) as target_count from xplan.client_contact where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
