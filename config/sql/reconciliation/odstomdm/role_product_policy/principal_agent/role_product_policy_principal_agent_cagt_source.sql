select count(*) as source_count, 0 as exception_count, 'NA' as comments
from principal.agnt agnt
left join principal.cagt cagt on agnt.id=cagt.id 
right join principal.plcy plcy on plcy.policy_id=cagt.policy_id
where agnt.fd_flag='Y' and plcy.endl='0'