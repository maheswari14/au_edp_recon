Select count(*) as target_count from peoplepoint.ecl_acmfacilitytype where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
