select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ros.person person
where trim(both(person.telephone_bh)) <> ''
and lower(trim(person.telephone_bh)) is not null
and op <> 'D'