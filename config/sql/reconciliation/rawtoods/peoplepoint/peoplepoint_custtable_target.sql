Select count(*) 
from peoplepoint.custtable
where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'  
