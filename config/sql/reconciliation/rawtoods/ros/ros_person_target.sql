Select count(*) as target_count from ros.person where date(change_timestamp)= '{{attributes.workflow_execution_dt_without_time}}'
