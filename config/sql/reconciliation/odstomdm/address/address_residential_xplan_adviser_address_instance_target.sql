select  count(*) as target_count 
from  mdm.c_address_i
where eng_system like '%Xplan%'
and src_address_type IN ('R')
and source_table='adviser_address'
and eng_active = 1;