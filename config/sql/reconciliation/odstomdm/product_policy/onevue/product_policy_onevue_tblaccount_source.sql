select count(distinct tbla.acctno) as source_count, 0 as exception_count, 'NA' as comments
from onevue.tblcustomer cust
left join onevue.tblcustomeraccount tblca on cust.custid=tblca.custid
right join onevue.tblaccount tbla on tbla.acctno=tblca.acctno