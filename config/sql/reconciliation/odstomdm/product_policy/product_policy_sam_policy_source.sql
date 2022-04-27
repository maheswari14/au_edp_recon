select count(*) as source_count, 0 as exception_count, 'apply for parent_pol filter as per PG-4593' as comments
from sam.policy 
where parent_pol is null or parent_pol = 0