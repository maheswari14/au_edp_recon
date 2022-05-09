select f.extracted_count as source_count,(f.inserted_count+f.updated_count+f.exception_count+f.unchanged_count) as target_count, f.exception_count , 'NA' as comments 
from controldb.workflow_execution B 
join controldb.workflow_task_execution C 
on B.workflow_execution_id=C.workflow_execution_id 
join controldb.workflow_task D 
on C.workflow_task_id=D.workflow_task_id 
join controldb.workflow A 
on A.workflow_id=B.workflow_id 
join  controldb.workflow_task_audit_logs F 
on C.workflow_task_execution_id=F.workflow_task_execution_id 
where  workflow_name='peoplepoint_src_to_mdm'
and source_object_name ='{{params.peoplepoint_source_db}}.dbo.custtable'
and task_name in ('DMS') 
and date(execution_dt)= '{{arguments.workflow_execution_dt}}' 
