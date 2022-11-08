select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from SAM.persons person
where trim(both(person.phone_work )) <> ''
and lower(trim(person.phone_work)) is not null
and op <> 'D'

