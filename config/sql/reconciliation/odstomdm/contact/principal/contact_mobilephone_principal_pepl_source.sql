select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from principal.pepl
where trim(both(pepl.mobile_no )) <> ''
and lower(trim(pepl.mobile_no)) is not null
and op <> 'D'
