select count(*) as source_count, 0 as exception_count, 'NA' as comments 
from ros.person a
join ros.address b
on a.mail_address_id = b.address_id
where b.op <> 'D'