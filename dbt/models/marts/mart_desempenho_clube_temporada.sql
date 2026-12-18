with estatisticas as (
    select
        temporada,
        clube,
        count(*) filter (where estatisticas_disponiveis) as jogos_com_estatisticas,
        round((avg(posse_de_bola_pct) filter (where estatisticas_disponiveis))::numeric, 2) as posse_de_bola_media_pct,
        round((avg(precisao_passes_pct) filter (where estatisticas_disponiveis))::numeric, 2) as precisao_passes_media_pct,
        round((avg(chutes) filter (where estatisticas_disponiveis))::numeric, 2) as chutes_media,
        round((avg(chutes_no_alvo) filter (where estatisticas_disponiveis))::numeric, 2) as chutes_no_alvo_media,
        round((avg(passes) filter (where estatisticas_disponiveis))::numeric, 2) as passes_media,
        round((avg(faltas) filter (where estatisticas_disponiveis))::numeric, 2) as faltas_media,
        round((avg(escanteios) filter (where estatisticas_disponiveis))::numeric, 2) as escanteios_media
    from {{ ref('stg_estatisticas') }}
    group by temporada, clube
)

select
    c.temporada,
    c.posicao,
    c.clube,
    c.jogos,
    c.vitorias,
    c.empates,
    c.derrotas,
    c.gols_pro,
    c.gols_contra,
    c.saldo_gols,
    c.pontos,
    c.aproveitamento_pct,
    e.jogos_com_estatisticas,
    e.posse_de_bola_media_pct,
    e.precisao_passes_media_pct,
    e.chutes_media,
    e.chutes_no_alvo_media,
    e.passes_media,
    e.faltas_media,
    e.escanteios_media
from {{ ref('mart_classificacao') }} c
left join estatisticas e
on e.temporada = c.temporada
and e.clube = c.clube