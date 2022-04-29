select count(*) as source_count, 0 as exception_count, 'NA' as comments
from procura.cltdept a
join procura.orders b on b.dept_id = a.dept_id and b.client_id = a.cltvisitor_id
join procura.departments d on d.dept_id = a.dept_id
join procura.clients e on e.client_id = a.cltvisitor_id and e.attendance = 'F'