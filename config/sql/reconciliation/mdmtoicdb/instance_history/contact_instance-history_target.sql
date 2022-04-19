
With a as 
(Select source_system_id,new_master_id,
source_participant_id,
new_master_participant_id,new_mdm_active,source_system_table,source_system,
new_contact_type,new_contact_value,new_contact_source_valid_flag,rank() over (partition by source_system_id,source_system order by change_date desc) as rnk
from icdb_mdm.instance_contact_history)

select  count(*) as target_count 
from  a
where rnk = 1