SELECT count(1) as source_count, 0 as exception_count , 'NA' as comments
FROM raw_zone_tst_peoplepoint.raw_peoplepoint_dbo_custtable
where accountnum ='CUS0011930'
and year = cast(extract(year from change_timestamp) as varchar)
and month = lpad(cast(extract(month from change_timestamp) as varchar),2,'0')
and day = lpad(cast(extract(day from change_timestamp) as varchar),2,'0')