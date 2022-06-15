select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.clientcontact clnt
join ultracs.client cli on clnt.clientid = cli.clientid
join mdm.c_participant_i par on par.source_id = cast(cli.clientid as text) and par.eng_system = 'Ultracs' and par.eng_active = 1
where  (length(regexp_replace(clnt.phonebusiness,'[^0-9]+','','g')) != 10 
or substring(regexp_replace(btrim(clnt.phonebusiness), '[^0-9]+', '', 'g') ,1 ,2) not in ('04','05'))
and clnt.phonebusiness is not null
and clnt.op <> 'D'