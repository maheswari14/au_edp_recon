With a as (select master_id,mdm_active,source_system,source_table,group_size
,participant_type,participant_title,participant_first_name,participant_middle_name,
participant_last_name,participant_marital_status,participant_date_of_birth,participant_deceased_date,
cast(participant_deceased_flag as varchar),
participant_deceased_proof,participant_death_certificate_number,
participant_employee_flag,
participant_corporate_name,participant_abn,participant_acn,participant_organisation_unit
--,active_role_flag,contactable_flag -- Yet to be developed correctly
,participant_funeral_director_flag
from icdb_mdm.master_participant)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a
