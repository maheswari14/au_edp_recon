select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from onevue.tblcustomer
where trim(both(tblcustomer.homefax)) <> '' 
and lower(trim(tblcustomer.homefax)) is not null
and op <> 'D'
