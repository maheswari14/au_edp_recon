select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from onevue.tblcustomer
where trim(both(tblcustomer.hometel )) <> ''
and lower(trim(tblcustomer.hometel)) is not null
and op <> 'D'
