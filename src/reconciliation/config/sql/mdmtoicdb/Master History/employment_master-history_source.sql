With a as (select master_id,master_participant_id,mdm_active,source_table,source_system,group_size,
e_type,e_number,e_start_date,e_end_date,e_status,salary_band,position_entry_date,job_info_effective_date
from icdb_mdm.master_employment)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a

 

 