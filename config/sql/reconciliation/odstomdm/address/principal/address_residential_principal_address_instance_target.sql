select count(*) as target_count
from  mdm.c_address_i
where eng_source_system = 'Principal'
and src_address_type = 'R'
and eng_active = 1
and participant_id not in ('2204708', '2218082', '2225918', '2685267')