Select count(*) as target_count from peoplepoint.ecl_acmfacilitytable where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
