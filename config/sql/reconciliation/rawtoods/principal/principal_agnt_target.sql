Select count(*) as target_count from principal.agnt where date(change_timestamp)= '{{attributes.workflow_execution_dt_without_time}}'
