With a as (select master_id,master_participant_id,mdm_active,source_table,source_system,group_size,
contact_type,contact_value
from icdb_mdm.master_contact)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a