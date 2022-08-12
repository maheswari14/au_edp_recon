Select count(*) as source_count, 0 as exception_count ,'NA' as comments 
from raw_zone_{{arguments.env}}_whics.raw_whics_whics_tw285 
where id_type = 'C' and date(change_timestamp) = '{{arguments.workflow_execution_dt}}'
