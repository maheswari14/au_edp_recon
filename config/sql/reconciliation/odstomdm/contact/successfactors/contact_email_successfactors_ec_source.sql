select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ec.employee employee
where trim(both(employee.personal_email_address )) <> ''
and lower(trim(employee.personal_email_address)) is not null
and op <> 'D'
