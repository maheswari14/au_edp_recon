select count(*) as target_count 
from  mdm.c_contact_i
where eng_source_system = 'Principal_Agent'
and src_contact_type='CONTACT_PHONE'
and eng_active = 1
