With a as (select source_system_id,master_id,
source_participant_id,
master_participant_id,mdm_active,source_system_table,source_system,
contact_type,contact_value,contact_source_valid_flag
from icdb_mdm.instance_contact)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a