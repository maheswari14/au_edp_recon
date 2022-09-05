Select count(*) as target_count from peoplepoint.ecl_acmresidenttype where date(change_timestamp)= '{{attributes.workflow_execution_dt_without_time}}'
