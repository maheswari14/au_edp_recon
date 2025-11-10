select (f.inserted_count+f.updated_count+f.deleted_count) as source_count, 0 as exception_count ,'NA' as comments
from controldb.workflow_execution B
join controldb.workflow_task_execution C
on B.workflow_execution_id=C.workflow_execution_id
join controldb.workflow_task D
on C.workflow_task_id=D.workflow_task_id
join controldb.workflow A
on A.workflow_id=B.workflow_id
join controldb.workflow_task_audit_logs F
on C.workflow_task_execution_id=F.workflow_task_execution_id
where workflow_name='{{params.garradin_workflow_name}}'
and task_name like '%glue_clients%'
--and source_object_name ='s3://raw-zone-{{params.source_object_env}}/landing/onevue/dbo/tblaccount/{{date_partition}}'
and source_object_name ='{{params.garradin_source_object_name}}.clients'
and date(execution_dt)=='{{arguments.workflow_execution_dt}}'
and f.extracted_count <> 0