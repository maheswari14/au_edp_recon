select count(*) as target_count 
from  mdm.c_contact_i
where eng_system = 'Ultracs'
and src_contact_type='EMAIL'
and eng_active = 1

--35325