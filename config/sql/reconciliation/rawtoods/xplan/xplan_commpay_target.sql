Select count(*) as target_count from xplan.commpay where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
