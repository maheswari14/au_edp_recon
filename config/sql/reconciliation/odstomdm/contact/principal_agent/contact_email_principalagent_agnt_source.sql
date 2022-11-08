select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from principal.agnt agnt
where trim(both(agnt.email_addr )) <> ''
and lower(trim(agnt.email_addr)) is not null
and op <> 'D' and fd_flag='Y'
