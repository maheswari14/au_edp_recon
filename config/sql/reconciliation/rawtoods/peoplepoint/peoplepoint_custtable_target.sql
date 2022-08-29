Select count(*) as target_count from peoplepoint.custtable where cast(date(change_timestamp) as varchar) = '{{attributes.workflow_execution_dt_without_time}}'
