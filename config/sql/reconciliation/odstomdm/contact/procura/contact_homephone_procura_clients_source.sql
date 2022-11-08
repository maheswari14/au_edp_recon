select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from procura.clients clients
where trim(both(clients.home_phone )) <> ''
and lower(trim(clients.home_phone)) is not null
and op <> 'D' and attendance = 'F'
