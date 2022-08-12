select count(*) as source_count, 0 as exception_count ,'NA' as comments 
from raw_zone_{{arguments.env}}_procura.raw_procura_dbo_clients
where attendance = 'F' and date(change_timestamp) = '{{arguments.workflow_execution_dt}}'
