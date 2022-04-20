select count(*) as source_count, 0 as exception_count, 'NA' as comments 
from procura.clients 
where   (((curr_addr1 is not null or curr_addr2 is not NULL or curr_city is not NULL or curr_prov is not NULL 
           or curr_cntry is not NULL or curr_post is not NULL) and mailaddr = 'C')
   or ((permaddr_1 is not null or permaddr_2 is not NULL or perm_city is not NULL or perm_prov is not NULL 
         or perm_cntry is not NULL or perm_post is not NULL) and mailaddr = 'P' ))
   and op <> 'D' and attendance = 'F';