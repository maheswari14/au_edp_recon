select 
 count(*) as target_count
from icdb_mdm.instance_address
where mdm_active = true
