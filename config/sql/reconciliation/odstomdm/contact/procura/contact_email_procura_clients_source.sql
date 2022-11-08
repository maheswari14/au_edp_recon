select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from procura.clients clients
where trim(both(clients.emailaddr )) <> ''
and lower(trim(clients.emailaddr)) is not null
and op <> 'D' and attendance = 'F'
