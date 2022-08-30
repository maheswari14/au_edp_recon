Select count(*) as target_count from xplan.adviser_data where date(change_timestamp)= '{{attributes.workflow_execution_dt_without_time}}'
