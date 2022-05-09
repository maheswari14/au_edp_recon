select count(*) as source_count, 0 as exception_count, 'NA' as comments
from procura.funders a
join procura.orders b
on a.funder_id = b.funder_id
join procura.cltdept c
on b.dept_id = c.dept_id and b.client_id = c.cltvisitor_id
join procura.clients cli
on cli.client_id = c.cltvisitor_id