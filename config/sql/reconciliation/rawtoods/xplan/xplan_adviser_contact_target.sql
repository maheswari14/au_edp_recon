Select count(*) as target_count from xplan.adviser_contact where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
