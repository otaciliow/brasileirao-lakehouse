select
    temporada,
    clube,
    atleta,
    count(*) as gols,
    count(*) filter (where lower(tipo_de_gol) like '%penalty%') as gols_penalti,
    count(*) filter (where lower(tipo_de_gol) like '%contra%') as gols_contra
from {{ ref('stg_gols') }}
where atleta is not null
group by temporada, clube, atleta