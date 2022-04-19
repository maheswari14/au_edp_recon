select count(*) as source_count, 0 as exception_count, 'NA' as comments
from procura.clients where attendance = 'F' ;
