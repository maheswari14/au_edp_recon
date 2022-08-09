Select count(*) as target_count from peoplepoint.dirpartyaddressrelationship where date(change_timestamp)= '{{arguments.workflow_execution_dt}}'
