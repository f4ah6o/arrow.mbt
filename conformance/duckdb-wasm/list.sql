SELECT label, entries FROM (VALUES (1,'recent',[9007199254740993::BIGINT,NULL,-1]),(2,'empty',[]::BIGINT[]),(3,'unknown',NULL::BIGINT[])) AS t(pos,label,entries) ORDER BY pos;
