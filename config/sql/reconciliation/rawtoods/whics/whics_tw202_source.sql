select (f.inserted_count+f.updated_count+f.deleted_count) as source_count, f.exception_count ,'NA' as comments
from controldb.workflow_execution B
join controldb.workflow_task_execution C
on B.workflow_execution_id=C.workflow_execution_id
join controldb.workflow_task D
on C.workflow_task_id=D.workflow_task_id
join controldb.workflow A
on A.workflow_id=B.workflow_id
join controldb.workflow_task_audit_logs F
on C.workflow_task_execution_id=F.workflow_task_execution_id
where workflow_name='whics_src_to_mdm'
and task_name like '%glue_tw202_cdc'
and source_object_name ='s3://raw-zone-{{params.source_object_env}}/landing/whics/whics/tw202/{{date_partition}}'
and f.extracted_count <> 0


--select count(*) as source_count, 0 as exception_count ,'NA' as comments
--from raw_zone_{{arguments.env}}_whics.raw_whics_whics_tw202
--where customer is not null