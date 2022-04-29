select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ros.person person
where trim(both(person.fax_number )) <> ''
and lower(trim(person.fax_number)) is not null
and op <> 'D'