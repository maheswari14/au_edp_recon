Select count(*) 
from ec.employee
where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'  
