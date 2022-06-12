select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.clientcontact clnt
join ultracs.client cli 
on clnt.clientid = cli.clientid
where (length(regexp_replace(clnt.phoneprivate,'[^0-9]+','','g')) !=10
or substring(regexp_replace(trim(clnt.phoneprivate),'[^0-9]+','','g') ,1,2) not in ('04','05'))
and clnt.phoneprivate is not null
and clnt.op <> 'D'
