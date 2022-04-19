With a as 
(Select master_id,new_master_participant_id,new_mdm_active,new_source_table,new_source_system,new_group_size,
new_address_type,new_address_line_1,new_address_line_2,new_address_line_3,new_address_line_4,new_suburb, 
new_state, new_post_code, new_country,
new_dpid, new_returned_mail_flag, new_unmailable_mail_flag, new_preffered_address_flag,rank() over (partition by master_id order by change_date desc) as rnk
from icdb_mdm.master_address_history)
select  count(*) as target_count 
from  a
where rnk = 1


 