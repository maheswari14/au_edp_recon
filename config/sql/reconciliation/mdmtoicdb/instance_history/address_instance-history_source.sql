With a as
(select source_system_id,master_id,source_participant_id,
master_participant_id,mdm_active,source_system_table,source_system,address_type,
address_line_1, address_line_2, address_line_3, address_line_4, suburb, state, post_code, country,
dpid, returned_mail_flag, unmailable_mail_flag, address_set, address_source_valid_flag
from icdb_mdm.instance_address)

select 
 count(*) as source_count
,0 as exception_count
,'NA' as comments
from  a