With a as (
select t4.accountnum,t4.partyid,t1.dataareaid,t4.recid, row_number() over (partition by t4.accountnum order by t1.recid asc) as rn,t1.state,t1.city,t1.zipcode,t1.address,t4.ECL_ACMResident,t3.isprimary,
  t1.countryregionid, t1.op, deceased_indicator, t1.change_timestamp
 from peoplepoint.address t1
left join peoplepoint.dirpartyaddressrelationshi1066 t2
 on t2.refcompanyid = t1.dataareaid     
 and t2.addressrecid = t1.recid
left join peoplepoint.dirpartyaddressrelationship t3 
on t3.recid = t2.partyaddressrelationshiprecid 
 and t3.isprimary = '1'   
 join peoplepoint.custtable t4
 on t3.partyid = t4.partyid 
 and ECL_ACMResident = '1'
 and t1.dataareaid in ('aun','263','252')
 and t1.op <> 'D'
 and t2.op <> 'D'
 and t3.op <> 'D'
 and t4.op <> 'D'
)

select count(*) as source_count, 0 as exception_count, 'There are some known issues' as comments 
from a 
where rn=1
and address is not null