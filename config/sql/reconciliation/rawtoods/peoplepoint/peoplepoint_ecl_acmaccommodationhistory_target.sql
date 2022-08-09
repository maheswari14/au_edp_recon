Select count(*) as target_count from peoplepoint.ecl_acmaccommodationhistory where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
