select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from peoplepoint.custtable custtable
where trim(both(custtable.telefax)) <> ''
and lower(trim(custtable.telefax)) is not null
and op <> 'D'
