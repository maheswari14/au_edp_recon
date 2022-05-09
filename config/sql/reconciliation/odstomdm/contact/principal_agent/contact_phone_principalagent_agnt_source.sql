select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from principal.agnt agnt
where trim(both(agnt.ph_bus)) <> ''
and lower(trim(agnt.ph_bus)) is not null
and op <> 'D' and fd_flag='Y'
