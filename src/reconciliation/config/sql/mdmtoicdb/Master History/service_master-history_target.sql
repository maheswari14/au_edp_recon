With a as 
(Select master_id,new_mdm_active,new_source_system,new_source_table,new_group_size,
new_s_type,new_s_number,new_s_start_date,new_s_end_date,new_s_status,new_s_description,new_incoming_settlement_date,
new_member_service_category_code,new_member_service_category_desc,rank() over (partition by master_id order by change_date desc) as rnk
from icdb_mdm.master_service_history)

select  count(*) as target_count
from  a
where rnk = 1