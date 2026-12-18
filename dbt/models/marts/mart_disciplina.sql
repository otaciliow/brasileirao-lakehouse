select
    temporada,
    clube,
    atleta,
    count(*) filter (where cartao = 'Amarelo') as cartoes_amarelos,
    count(*) filter (where cartao = 'Vermelho') as cartoes_vermelhos,
    count(*) as cartoes_total
from {{ ref('stg_cartoes') }}
where atleta is not null
group by temporada, clube, atleta