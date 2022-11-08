select count(distinct plcy.policy_id) as source_count, 0 as exception_count, 'NA' as comments
from  principal.plcy plcy
join principal.cagt cagt on plcy.policy_id=cagt.policy_id
join principal.agnt agnt on agnt.id=cagt.id and agnt.fd_flag='Y'