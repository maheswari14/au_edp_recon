select count(*) as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.client a   
left join ultracs.clientcontact b 
on a.clientid = b.clientid
where (b.ResAddr1 is not null or
b.ResAddr2 is not null or 
b.ResSuburb is not null or 
b.ResPostcode is not null)
and b.op <>'D';