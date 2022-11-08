select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ros.person person
where trim(both(person.email_Address )) <> ''
and lower(trim(person.email_Address)) is not null
and op <> 'D'
