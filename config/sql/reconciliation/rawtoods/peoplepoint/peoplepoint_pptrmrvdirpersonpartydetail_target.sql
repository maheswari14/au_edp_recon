Select count(*) as target_count from peoplepoint.pptrmrvdirpersonpartydetail where date(change_timestamp)= '{{attributes.workflow_execution_dt_without_time}}'
