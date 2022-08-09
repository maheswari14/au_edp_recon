Select count(*) as target_count from ros.product_holding_fo_pharmacy where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
