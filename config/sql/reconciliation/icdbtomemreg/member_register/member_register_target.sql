select members_evaluated_count + exception_count as target_count, exception_count from

(select count(*) as members_evaluated_count from(
select distinct mr.participant_id from member_repo.member_register mr
inner join member_repo.bre_workflow_execution_details we on 1=1
where mr.workflow_execution_id = we.current_bre_workflow_execution_id 
	and cast(mr.created_date as date) = cast(we.current_bre_execution_dt as date)
)A ) as members_evaluated_count, 

(select count(*) as exception_count from(
select distinct ex.participant_id from member_repo.participant_exception ex
inner join member_repo.bre_workflow_execution_details we on 1=1
where ex.workflow_execution_id = we.current_bre_workflow_execution_id
	and cast(ex.created_date as date) = cast(we.current_bre_execution_dt as date)
)B) as exception_count