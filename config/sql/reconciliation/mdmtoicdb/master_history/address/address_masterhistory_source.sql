With a as (select master_id,master_participant_id,mdm_active,source_table,source_system,group_size,
address_type,address_line_1,address_line_2,address_line_3,address_line_4,suburb, state, post_code, country,
dpid, returned_mail_flag, unmailable_mail_flag, preffered_address_flag
from icdb_mdm.master_address)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a