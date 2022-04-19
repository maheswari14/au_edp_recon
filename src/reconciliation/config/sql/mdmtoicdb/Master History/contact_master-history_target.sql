With a as 
(Select master_id,new_master_participant_id,new_mdm_active,new_source_table,new_source_system,new_group_size,
new_contact_type,new_contact_value,rank() over (partition by master_id order by change_date desc) as rnk
from icdb_mdm.master_contact_history)

select  count(*) as target_count
from  a
where rnk = 1