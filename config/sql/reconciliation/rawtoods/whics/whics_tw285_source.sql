SELECT   id_no as customer
, 'WHICS' as source_system, '' as client, '' as hpolicy
from raw_zone_{{arguments.env}}_whics.raw_whics_whics_tw285
where upper(id_type) = 'C'
