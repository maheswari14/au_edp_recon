select count(*) as target_count
from mdm.c_address_i c
where eng_source_system = 'WHICS'
and src_address_type = 'M'
and eng_active = 1