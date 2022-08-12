Select count(*) as source_count, 0 as exception_count ,'NA' as comments 
from raw_zone_{{arguments.env}}_peoplepoint.raw_peoplepoint_dbo_custtable
where ecl_acmresident = 1 and dataareaid in ('aun', '263', '252')  and date(change_timestamp) = '{{arguments.workflow_execution_dt}}'
