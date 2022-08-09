Select count(*) as target_count from procura.cltdept where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
