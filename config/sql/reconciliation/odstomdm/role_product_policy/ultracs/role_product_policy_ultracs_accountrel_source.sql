select count(*) as source_count, 0 as exception_count, 'NA' as comments
from  ultracs.accountrel a
join ultracs.account b on b.id = a.accountid
join ultracs.client c on b.clientid = c.clientid