select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.clientcontact clnt
join ultracs.client cli on cli.clientid = clnt.clientid
join mdm.c_participant_i par on par.source_id = cast(cli.clientid as text) and par.eng_system = 'Ultracs' and par.eng_active = 1
where clnt.faxnumber is not null
and clnt.op <> 'D'