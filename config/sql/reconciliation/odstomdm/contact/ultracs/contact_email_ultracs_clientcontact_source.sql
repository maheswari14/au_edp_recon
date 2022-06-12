select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.clientcontact clnt
join ultracs.client cli 
on clnt.clientid = cli.clientid
where clnt.emailaddress is not null
and clnt.op <> 'D'