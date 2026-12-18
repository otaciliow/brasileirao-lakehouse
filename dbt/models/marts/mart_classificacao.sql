with resultados as (
    select
        temporada,
        mandante as clube,
        gols_mandante as gols_pro,
        gols_visitante as gols_contra,
        case
            when gols_mandante > gols_visitante then 3
            when gols_mandante = gols_visitante then 1
            else 0
        end as pontos,
        case when gols_mandante > gols_visitante then 1 else 0 end as vitoria,
        case when gols_mandante = gols_visitante then 1 else 0 end as empate,
        case when gols_mandante < gols_visitante then 1 else 0 end as derrota
    from {{ ref('stg_partidas') }}

    union all

    select
        temporada,
        visitante as clube,
        gols_visitante as gols_pro,
        gols_mandante as gols_contra,
        case
            when gols_visitante > gols_mandante then 3
            when gols_visitante = gols_mandante then 1
            else 0
        end as pontos,
        case when gols_visitante > gols_mandante then 1 else 0 end as vitoria,
        case when gols_visitante = gols_mandante then 1 else 0 end as empate,
        case when gols_visitante < gols_mandante then 1 else 0 end as derrota
    from {{ ref('stg_partidas') }}
),

agregado as (
    select
        temporada,
        clube,
        count(*) as jogos,
        sum(vitoria) as vitorias,
        sum(empate) as empates,
        sum(derrota) as derrotas,
        sum(gols_pro) as gols_pro,
        sum(gols_contra) as gols_contra,
        sum(gols_pro) - sum(gols_contra) as saldo_gols,
        sum(pontos) as pontos
    from resultados
    group by temporada, clube
)

select
    temporada,
    row_number() over (
        partition by temporada
        order by pontos desc, vitorias desc, saldo_gols desc, gols_pro desc, clube
    ) as posicao,
    clube,
    jogos,
    vitorias,
    empates,
    derrotas,
    gols_pro,
    gols_contra,
    saldo_gols,
    pontos,
    round(100.0 * pontos / nullif(3 * jogos, 0), 2) as aproveitamento_pct
from agregado