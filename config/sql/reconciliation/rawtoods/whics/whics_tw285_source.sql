SELECT   id_no as customer
, 'WHICS' as source_system, '' as client, '' as hpolicy
from raw_zone_tst_whics.raw_whics_whics_tw285
where upper(id_type) = 'C'
