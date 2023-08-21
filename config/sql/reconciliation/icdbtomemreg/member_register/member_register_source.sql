select count(distinct d.participant_id) as source_count, 0 as exception_count, 'source_count includes icdb_cdc changes from mdm tables and the participants returned by delta rules. target_count includes count of members that are evaluated successfully & exception_count during current run. exception_count has to be fixed as per PG-15237' as comments
from member_repo.mdm_delta_participants d 
inner join member_repo.bre_workflow_execution_details we on 1=1
where d.change_timestamp between we.last_bre_execution_dt and we.current_bre_execution_dt