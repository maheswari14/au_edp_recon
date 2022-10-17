select '' as client,'' as  hpolicy, customer, 'WHICS' as source_system
from raw_zone_{{arguments.env}}_whics.raw_whics_whics_tw202
where customer is not null