select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from principal.pepl
where trim(both(pepl.phone )) <> ''
and lower(trim(pepl.phone)) is not null
and op <> 'D'
