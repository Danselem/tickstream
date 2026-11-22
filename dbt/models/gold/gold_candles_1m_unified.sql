{{ config(materialized="view") }}

-- One candle series for charts: live trade-built candles win where they exist;
-- archive klines fill the rest. `source` tells which path produced the row.
-- Written as CTEs + a left anti-join (rather than `not exists`) so the two paths
-- read once each and the plan is the same on Athena.
with live as (
    select
        symbol,
        candle_start,
        open,
        high,
        low,
        close,
        volume,
        notional,
        vwap,
        trade_count,
        volatility,
        cast('live' as varchar(5)) as source
    from {{ ref("gold_candles_1m") }}
),

hist as (
    select
        symbol,
        candle_start,
        open,
        high,
        low,
        close,
        volume,
        notional,
        vwap,
        trade_count,
        volatility,
        source
    from {{ ref("gold_candles_1m_hist") }}
),

archive_only as (
    select
        hist.symbol,
        hist.candle_start,
        hist.open,
        hist.high,
        hist.low,
        hist.close,
        hist.volume,
        hist.notional,
        hist.vwap,
        hist.trade_count,
        hist.volatility,
        hist.source
    from hist
    left join live
        on live.symbol = hist.symbol
        and live.candle_start = hist.candle_start
    where live.symbol is null
)

select *
from live

union all

select *
from archive_only
