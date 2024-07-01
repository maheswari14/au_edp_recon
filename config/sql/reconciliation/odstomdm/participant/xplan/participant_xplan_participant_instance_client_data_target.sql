select count(*) as target_count
from mdm.c_participant_i
where eng_source_system = 'Xplan' and source_table = 'client_data' and eng_active = 1