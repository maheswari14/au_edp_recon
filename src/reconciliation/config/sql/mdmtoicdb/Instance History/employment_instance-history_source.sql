With a as (select source_system_id,master_id,
source_participant_id,
master_participant_id,mdm_active,source_system_table,source_system,
e_type,e_number,e_start_date,e_end_date,e_status,salary_band,position_entry_date,
job_info_effective_date
from icdb_mdm.instance_employment)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a