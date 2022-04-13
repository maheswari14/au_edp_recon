select 
 count(*) as source_count
,0 as exception_count
,'NA' as comments
from  icdb_mdm.instance_product_policy 
where mdm_active = true