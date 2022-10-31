select  client,'' as  hpolicy, '' as customer, 'WHICS' as source_system
from raw_zone_{{arguments.env}}_whics.raw_whics_whics_tw208
where 1=1