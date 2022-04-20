select count(*) as source_count, 0 as exception_count, 'NA' as comments
from sam.persons
where ((home_add1 is not null and length(regexp_replace(home_add1,' ','','g'))> 0)  or 
(home_add2 is not null and length(regexp_replace(home_add2,' ','','g'))> 0) or 
(home_sub is not null and length(regexp_replace(home_sub,' ','','g'))> 0)  or 
(home_state is not null and length(regexp_replace(home_state,' ','','g'))> 0) or 
(home_pcode is not null  and length(regexp_replace(home_pcode,' ','','g'))> 0))
and op <> 'D';