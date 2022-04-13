select 
 count(*) as source_count
,0 as exception_count
,'NA' as comments
from  icdb_mdm.master_participant 
where mdm_active = true

