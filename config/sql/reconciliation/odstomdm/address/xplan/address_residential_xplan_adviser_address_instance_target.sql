select  count(*) as target_count 
from  mdm.c_address_i
where eng_source_system = 'Xplan'
and src_address_type = 'R'
and source_table='adviser_address'
and eng_active = 1