select count(*) as target_count
from mdm.c_participant_i
where eng_system = 'Xplan' and source_table in ('client_data', 'adviser_data');