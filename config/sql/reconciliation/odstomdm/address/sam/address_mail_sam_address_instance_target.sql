select count(*) as target_count
from  mdm.c_address_i
where eng_source_system = 'SAM'
and src_address_type = 'M'
and eng_active <> 0
and participant_id not in ('395229', '417523', '490490', '513563', '527236', '549616')
