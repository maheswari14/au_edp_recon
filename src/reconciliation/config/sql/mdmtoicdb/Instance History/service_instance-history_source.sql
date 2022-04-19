With a as (select source_system_id,master_id,mdm_active,source_system_table,source_system,s_type,
s_number, s_start_date, s_end_date, s_status, s_description, incoming_settlement_date, 
member_service_category_code, member_service_category_desc
from icdb_mdm.instance_service)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a