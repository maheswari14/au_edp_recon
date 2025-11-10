select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from garradin.namadr 
where ((na_adr1  is not null and length(regexp_replace(na_adr1,' ','','g'))> 0) or
na_adr2  is not null or 
na_adr3 is not null or 
na_adr4  is not null or 
na_suburb is not null or 
na_st  is not null or 
na_pc  is not null or 
--(country_of_res is not null and length(regexp_replace(country_of_res,' ','','g'))> 0)
)
and op <> 'D'