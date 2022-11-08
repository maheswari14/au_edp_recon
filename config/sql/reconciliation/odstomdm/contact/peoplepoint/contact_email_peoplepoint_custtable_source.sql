select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from peoplepoint.custtable custtable
where trim(both(custtable.email )) <> ''
and lower(trim(custtable.email)) is not null
and op <> 'D'
