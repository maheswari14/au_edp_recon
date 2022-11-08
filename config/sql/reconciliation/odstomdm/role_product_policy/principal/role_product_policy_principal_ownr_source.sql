select count(*) as source_count, 0 as exception_count, 'NA' as comments
from principal.pepl pepl 
left join principal.ownr ownr on ownr.id=pepl.id 
right join principal.plcy plcy on plcy.policy_id=ownr.policy_id
where endl = '0' and ownr.id is not null