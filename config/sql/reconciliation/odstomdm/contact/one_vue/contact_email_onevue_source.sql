select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from onevue.tblcustomer
where trim(both(tblcustomer.emailaddr1 )) <> ''
and lower(trim(tblcustomer.emailaddr1)) is not null
and op <> 'D'
