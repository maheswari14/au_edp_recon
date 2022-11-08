select count(*) as source_count, 0 as exception_count, 'NA' as comments
from ros.coverage a
join ros.person b
on a.person_cd = b.person_cd