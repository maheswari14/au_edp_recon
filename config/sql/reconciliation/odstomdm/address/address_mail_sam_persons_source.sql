select count(*) as source_count, 0 as exception_count, 'NA' as comments
from sam.persons
where ((post_add1 is not null and length(regexp_replace(post_add1,' ','','g'))> 0) or
(post_add2 is not null and  length(regexp_replace(post_add2,' ','','g'))> 0) or
(post_sub is not null and  length(regexp_replace(post_sub,' ','','g'))> 0) or
(post_state is not null and  length(regexp_replace(post_state,' ','','g'))> 0) or
(post_pcode is not null and  length(regexp_replace(post_pcode,' ','','g'))>0 ))
and op <> 'D'
and id not in ('395229', '417523', '490490', '513563', '527236', '549616')