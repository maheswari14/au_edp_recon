select f.extracted_count as source_count,(f.inserted_count+f.updated_count+f.exception_count+f.unchanged_count) as target_count, f.exception_count , 'NA' as comments
from controldb.workflow_execution B
JOin controldb.workflow_task_execution C
on B.workflow_execution_id=C.workflow_execution_id
JOIN controldb.workflow_task D
on C.workflow_task_id=D.workflow_task_id
JOIN controldb.workflow A
on A.workflow_id=B.workflow_id
JOIN controldb.workflow_task_audit_logs F
on C.workflow_task_execution_id=F.workflow_task_execution_id
where task_name = 'spark_tw202_cdc'
--and date(execution_dt)= '2021-03-17'
and date(execution_dt)= '{{arguments.workflow_execution_dt}}'
and lower(task_name) like '%tw202%'  and workflow_name='whics_src_to_mdm'
