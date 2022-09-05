select (f.inserted_count+f.updated_count+f.exception_count+f.unchanged_count) as target_count
from controldb.workflow_execution B
join controldb.workflow_task_execution C
on B.workflow_execution_id=C.workflow_execution_id
join controldb.workflow_task D
on C.workflow_task_id=D.workflow_task_id
join controldb.workflow A
on A.workflow_id=B.workflow_id
join controldb.workflow_task_audit_logs F
on C.workflow_task_execution_id=F.workflow_task_execution_id
where workflow_name='{{params.onevue_workflow_name}}'
and target_object_name='{{params.onevue_target_object_name}}/tblcustomeraccount/{{date_partition}}'
and task_name in ('glue-tblcustomeraccount')
and date(execution_dt)='{{arguments.workflow_execution_dt}}'
