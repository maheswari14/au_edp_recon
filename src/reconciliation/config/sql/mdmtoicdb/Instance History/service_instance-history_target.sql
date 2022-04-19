With a as 
(Select source_system_id,new_master_id,new_mdm_active,source_system_table,source_system,new_s_type,
new_s_number, new_s_start_date, new_s_end_date, new_s_status, new_s_description, new_incoming_settlement_date, 
new_member_service_category_code, new_member_service_category_desc
,rank() over (partition by source_system_id,source_system order by change_date desc) as rnk
from icdb_mdm.instance_service_history)

select  count(*) as target_count 
from  a
where rnk = 1