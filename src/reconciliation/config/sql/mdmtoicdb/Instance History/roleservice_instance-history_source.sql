With a as (select source_system_id,master_id,master_participant_id,
master_service_id,mdm_active,source_system_table,source_system,start_date, end_date, 
role_type, role_source
from icdb_mdm.instance_role_service)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a