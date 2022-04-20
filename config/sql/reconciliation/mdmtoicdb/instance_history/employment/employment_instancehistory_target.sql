With a as 
(Select source_system_id,new_master_id,
source_participant_id,
new_master_participant_id,new_mdm_active,source_system_table,source_system,
new_e_type,new_e_number,new_e_start_date,new_e_end_date,new_e_status,new_salary_band,new_position_entry_date,new_job_info_effective_date
,rank() over (partition by source_system_id,source_system order by change_date desc) as rnk
from icdb_mdm.instance_employment_history)

select  count(*) as target_count 
from  a
where rnk = 1