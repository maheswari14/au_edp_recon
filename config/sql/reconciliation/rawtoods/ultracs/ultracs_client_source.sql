select count(*) as source_count, 0 as exception_count ,'NA' as comments 
from raw_zone_{{arguments.env}}_ultracs.raw_ultracs_dbo_client
where class not in ('5','7','8','17') and date(change_timestamp) = '{{arguments.workflow_execution_dt}}'