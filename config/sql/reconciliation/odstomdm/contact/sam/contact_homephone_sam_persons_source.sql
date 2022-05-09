select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from SAM.persons person
where trim(both(person.phone_home )) <> ''
and lower(trim(person.phone_home)) is not null
and op <> 'D'
