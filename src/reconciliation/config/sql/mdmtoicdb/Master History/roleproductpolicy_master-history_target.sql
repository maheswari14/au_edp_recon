With a as 
(Select master_id,new_master_participant_id, new_master_product_policy_id, new_mdm_active,
new_start_date,new_end_date,new_role_type,new_role_source,rank() over (partition by master_id order by change_date desc) as rnk
from icdb_mdm.master_role_product_policy_history)

select  count(*) as target_count
from  a
where rnk = 1