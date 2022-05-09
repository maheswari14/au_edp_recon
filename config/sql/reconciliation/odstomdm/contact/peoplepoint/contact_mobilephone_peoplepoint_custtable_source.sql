select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from peoplepoint.custtable custtable
where trim(both(custtable.cellularphone)) <> ''
and lower(trim(custtable.cellularphone)) is not null
and op <> 'D'
