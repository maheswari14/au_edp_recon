select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.clientcontact clnt
join ultracs.client cli on cli.clientid = clnt.clientid
where clnt.faxnumber is not null
and clnt.op <> 'D'