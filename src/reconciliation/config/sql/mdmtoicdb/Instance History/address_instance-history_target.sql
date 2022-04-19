With a as 
(Select source_system_id,new_master_id,source_participant_id,
new_master_participant_id,new_mdm_active,source_system_table,source_system,new_address_type,
new_address_line_1, new_address_line_2, new_address_line_3, new_address_line_4, new_suburb, new_state, new_post_code, 
new_country, new_dpid, new_returned_mail_flag, new_unmailable_mail_flag, new_address_set, new_address_source_valid_flag,rank() over (partition by source_system_id,source_system order by change_date desc) as rnk
from icdb_mdm.instance_address_history)

select  count(*) as target_count 
from  a
where rnk = 1