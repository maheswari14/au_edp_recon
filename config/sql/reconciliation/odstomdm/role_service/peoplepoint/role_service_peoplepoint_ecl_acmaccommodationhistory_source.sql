select count(*) as source_count, 0 as exception_count, 'NA' as comments
from peoplepoint.custtable c
left join peoplepoint.ecl_acmaccommodationhistory a 
on c.accountnum = a.custaccount 
where a.dataareaid in ('aun', '263', '252')