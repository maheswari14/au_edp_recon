select '' as client, hpolicy, '' as customer, 'WHICS' as source_system
from raw_zone_{{arguments.env}}_whics.raw_whics_whics_tw304
where 1=1