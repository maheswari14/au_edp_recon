Select count(*) as target_count from peoplepoint.custtable where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'  
