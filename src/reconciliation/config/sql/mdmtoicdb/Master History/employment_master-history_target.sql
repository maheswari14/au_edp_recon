With a as 
(Select master_id,new_master_participant_id,new_mdm_active,new_source_table,new_source_system,new_group_size,
new_e_type,new_e_number,new_e_start_date,new_e_end_date,new_e_status,new_salary_band,new_position_entry_date,new_job_info_effective_date
,rank() over (partition by master_id order by change_date desc) as rnk
from icdb_mdm.master_employment_history)

select  count(*) as target_count 
from  a
where rnk = 1