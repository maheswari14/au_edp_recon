select f.extracted_count as source_count,f.exception_count , 'NA' as comments
from controldb.workflow_execution B
join controldb.workflow_task_execution C
on B.workflow_execution_id=C.workflow_execution_id
join controldb.workflow_task D
on C.workflow_task_id=D.workflow_task_id
join controldb.workflow A
on A.workflow_id=B.workflow_id
join controldb.workflow_task_audit_logs F
on C.workflow_task_execution_id=F.workflow_task_execution_id
where workflow_name='{{params.ros_workflow_name}}'
and source_object_name='{{params.ros_source_object_name}}.product_holding_fo_pharmacy'
and task_name in ('glue_product_holding_fo_pharmacy_extract')
and date(execution_dt)='{{arguments.workflow_execution_dt}}'
