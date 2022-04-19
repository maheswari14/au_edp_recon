With a as 
(Select source_system_id,new_master_id,new_master_participant_id,
new_master_service_id,new_mdm_active,source_system_table,source_system,new_start_date, new_end_date, 
new_role_type, new_role_source
,rank() over (partition by source_system_id,source_system order by change_date desc) as rnk
from icdb_mdm.instance_role_service_history)

select  count(*) as target_count 
from  a
where rnk = 1