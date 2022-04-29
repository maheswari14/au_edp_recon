select count(*) as source_count, 0 as exception_count, 'NA' as comments
from peoplepoint.ecl_acmaccommodationhistory a 
inner join peoplepoint.ecl_acmfacilitytable b
on ltrim(rtrim(a.facilityid)) = ltrim(rtrim(b.facilityid)) and b.dataareaid in ('aun')