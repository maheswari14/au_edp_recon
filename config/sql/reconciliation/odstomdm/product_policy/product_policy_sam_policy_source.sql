select count(*) as source_count, 0 as exception_count, 'NA' as comments
from sam.policy 
where bypass_reason is null