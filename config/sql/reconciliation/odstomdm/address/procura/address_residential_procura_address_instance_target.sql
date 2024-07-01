select count(*) as target_count 
from  mdm.c_address_i
where eng_source_system = 'Procura' and src_address_type = 'R'  and eng_active = 1