select count(*) as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.client a   
left join ultracs.clientcontact b 
on a.clientid = b.clientid
where (b.MailAddr1 is not null or
b.MailAddr2 is not null or 
b.MailSuburb is not null or 
b.MailPostcode is not null)
and b.op <>'D';