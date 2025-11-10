select count(a.client)  as source_count, 0 as exception_count, 'NA' as comments
from garradin.owners a
join garradin.pfolios b
on a.pfolio = b.pfolio