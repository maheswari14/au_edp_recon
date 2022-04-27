select count(*) as source_count, 0 as exception_count, 'The target query has excluded some records with null/blank addresses as the fix for this was not in place during initial deployment on 12/11/2020.' as comments
from sam.persons
where ((post_add1 is not null and length(regexp_replace(post_add1,' ','','g'))> 0) or
(post_add2 is not null and  length(regexp_replace(post_add2,' ','','g'))> 0) or
(post_sub is not null and  length(regexp_replace(post_sub,' ','','g'))> 0) or
(post_state is not null and  length(regexp_replace(post_state,' ','','g'))> 0) or
(post_pcode is not null and  length(regexp_replace(post_pcode,' ','','g'))>0 ))
and op <> 'D'