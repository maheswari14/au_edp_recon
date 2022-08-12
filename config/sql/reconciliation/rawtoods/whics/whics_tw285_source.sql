Select count(*)  from raw_zone_{{arguments.env}}_whics.raw_whics_whics_tw285 
where id_type = 'C' and date(change_timestamp) = '{{arguments.workflow_execution_dt}}'
