Select count(*) as target_count from procura.orders where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
