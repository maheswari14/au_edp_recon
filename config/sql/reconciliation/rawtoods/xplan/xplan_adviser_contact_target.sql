Select count(*) as target_count from xplan.adviser_contact where date(change_timestamp)= '{{attributes.workflow_execution_dt_without_time}}'
