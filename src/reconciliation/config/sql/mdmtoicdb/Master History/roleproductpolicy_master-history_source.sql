With a as (select master_id,master_participant_id, master_product_policy_id, mdm_active,
start_date,end_date,role_type,role_source
from icdb_mdm.master_role_product_policy)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a