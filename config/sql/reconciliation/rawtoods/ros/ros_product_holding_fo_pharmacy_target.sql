Select count(*) as target_count from ros.product_holding_fo_pharmacy where date(change_timestamp)= '{{attributes.workflow_execution_dt_without_time}}'
