select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from principal.pepl
where trim(both(pepl.email_addr )) <> ''
and lower(trim(pepl.email_addr)) is not null
and op <> 'D'
