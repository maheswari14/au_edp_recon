select count(*) as target_count 
from  mdm.c_contact_i
where eng_source_system = 'Xplan'
and src_contact_type='MOBILE_PHONE'
and eng_active = 1
and source_table='adviser_contact'