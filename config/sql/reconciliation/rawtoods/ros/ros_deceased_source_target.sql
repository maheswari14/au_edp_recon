Select count(*) as target_count from ros.deceased_source where date(change_timestamp)= '{{attributes.workflow_execution_dt_without_time}}'
