select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ros.person person
where trim(both(person.telephone_ah )) <> ''
and lower(trim(person.telephone_ah)) is not null
and op <> 'D'
