select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from onevue.tblcustomer
where trim(both(tblcustomer.emailaddr2))  is not null 
and lower(trim(tblcustomer.emailaddr2)) is not null
and op <> 'D'
