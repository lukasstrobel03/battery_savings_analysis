import os
import sys

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyspark.sql.functions as F

from pathlib import Path
from pyspark.sql import SparkSession, DataFrame, Window


os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

data_path = Path(__file__).parents[1] / "data"

MODULE_KWH = 5
MAX_MODULES = 10
INVERTER_EUR = 1250
MODULE_EUR = 850
LIFETIME_YEARS = 10
POWER_KW = 8
ROUND_TRIP_EFF = 0.90
USABLE_SHARE = 0.80
INTERVAL_H = 0.25

ETA = ROUND_TRIP_EFF ** 0.5
STEP_KWH = POWER_KW * INTERVAL_H
STRATEGIES = ("greedy", "peak_priority")


def load_dataset() -> DataFrame:
    """Load all the parquet files."""

    spark = SparkSession.builder \
        .appName("SPBD Project Analysis") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()

    readings = spark.read \
        .parquet(str(data_path))
    readings = _calculcate_reading_intervals(readings)
    return _add_tariff_periods(_add_minutes_of_day(readings))


def _calculcate_reading_intervals(readings: DataFrame) -> DataFrame:
    """Extract the kw that changed after every reading."""
    INTERVAL = 900 # 15 Minute interval in seconds

    w_cum = Window.partitionBy("Meter") \
        .orderBy("time") \
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    
    raw = readings.select(
        "Meter",
        F.col("Date").cast("timestamp").cast("long").alias("time"),
        F.col("Reading").cast("double").alias("reading"),
    ) \
    .dropna() \
    .dropDuplicates(["Meter", "time"]) \
    .withColumn("mx", F.max("reading").over(w_cum)) \
    .filter(F.col("reading") >= F.col("mx")) \
    .drop("mx")

    # before = readings.count()
    # after = raw.count()
    # print(before - after)

    window = Window.partitionBy("Meter").orderBy("time")
    segments = raw \
        .withColumn("t1", F.lead("time").over(window)) \
        .withColumn("r1", F.lead("reading").over(window)) \
        .filter(F.col("t1").isNotNull())

    first = F.ceil(F.col("time") / INTERVAL) * INTERVAL
    last = (F.ceil(F.col("t1") / INTERVAL) - 1) * INTERVAL

    grid = segments \
        .withColumn("first", first.cast("long")) \
        .withColumn("last", last.cast("long")) \
        .filter(F.col("first") <= F.col("last")) \
        .withColumn("g", F.explode(F.sequence("first", "last", F.lit(INTERVAL)))) \
        .withColumn(
            "counter",
            F.col("reading") + (F.col("r1") - F.col("reading")) * (F.col("g") - F.col("time")) / (F.col("t1") - F.col("time")),
        ) \
        .select("Meter", "g", "counter")

    wg = Window.partitionBy("Meter").orderBy("g")
    intervals = grid \
        .withColumn("next_g", F.lead("g").over(wg)) \
        .withColumn("next_counter", F.lead("counter").over(wg)) \
        .filter(F.col("next_g") - F.col("g") == INTERVAL) \
        .withColumn("kwh", F.col("next_counter") - F.col("counter")) \
        .withColumn("interval_start", F.timestamp_seconds("g")) \
        .select("Meter", "interval_start", "kwh")   
    return intervals


def _add_minutes_of_day(readings: DataFrame) -> DataFrame:  
    return readings \
        .withColumn(
            "minute_of_day", 
            F.hour("interval_start") * 60 + F.minute("interval_start")
        )


def _add_tariff_periods(readings: DataFrame) -> DataFrame:
    """Add the tariff periods."""
    min_of_day = F.col("minute_of_day")

    # 10 * 60 + 30 correlates to 10:30,
    # 8 * 60 to 8:00 and so on
    readings = readings \
        .withColumn(
            "trio_period",
            F.when((min_of_day >= 22 * 60) | (min_of_day < 8 * 60), "off-peak")
            .when(((min_of_day >= 10 * 60 + 30) & (min_of_day < 13 * 60)) | ((min_of_day >= 19 * 60 + 30) & (min_of_day < 21 * 60)), "peak")
            .otherwise("mid-peak")
        ) \
        .withColumn(
            "trio_price",
            F.when(F.col("trio_period") == "off-peak", 0.1087)
            .when(F.col("trio_period") == "mid-peak", 0.1690)
            .otherwise(0.2495)
        ) \
        .withColumn(
            "bi_period",
            F.when((min_of_day >= 22 * 60) | (min_of_day < 8 * 60), "off-peak")
            .otherwise("standard_hours")
        ) \
        .withColumn(
            "bi_price",
            F.when(F.col("bi_period") == "off-peak", 0.1087)
            .otherwise(0.1988)
        ) \
        .withColumn("standard_period", F.lit("standard")) \
        .withColumn("standard_price", F.lit(0.1654))
    return readings


def calculate_baseline_prices(readings: DataFrame) -> DataFrame:
    """Calculate the annual cost for all electricity plans."""
    readings = readings \
        .withColumn("trio_price", F.col("kwh") * F.col("trio_price")) \
        .withColumn("bi_price", F.col("kwh") * F.col("bi_price")) \
        .withColumn("standard_price", F.col("kwh") * F.col("standard_price")) \
        .select("Meter", "trio_price", "bi_price", "standard_price")

    readings = readings \
        .groupBy("Meter") \
        .agg(
            F.round(F.sum("trio_price"), 2).alias("total_trio_price"),
            F.round(F.sum("bi_price"), 2).alias("total_bi_price"),
            F.round(F.sum("standard_price"), 2).alias("total_standard_price"),
        ) \
        .sort("Meter")

    return readings \
        .withColumn("change_to_bi", F.round(F.col("total_bi_price") - F.col("total_trio_price"), 2)) \
        .withColumn("change_to_standard", F.round(F.col("total_standard_price") - F.col("total_trio_price"), 2)) \


def characterize_consumption_patterns(readings: DataFrame) -> DataFrame:
    """Characterize the specific consumption patterns of each customer."""
    e = readings \
        .withColumn("date", F.to_date("interval_start")) \
        .withColumn("month", F.month("interval_start"))

    kwh, month, period = F.col("kwh"), F.col("month"), F.col("trio_period")
    
    share = lambda p: F.round(F.sum(F.when(period == p, kwh)) / F.sum(kwh) * 100, 1)
    season = lambda months: F.avg(F.when(month.isin(*months), kwh))

    slots = e.groupBy("Meter").agg(
        F.round(F.sum(kwh)).alias("kwh_year"),
        share("off-peak").alias("Offpeak_pct"),
        share("mid-peak").alias("Midpeak_pct"),
        share("peak").alias("Peak_pct"),
        F.round(season([12, 1, 2]) * 96, 2).alias("Winter_kwh_day"),
        F.round(season([3, 4, 5]) * 96, 2).alias("Spring_kwh_day"),
        F.round(season([6, 7, 8]) * 96, 2).alias("Summer_kwh_day"),
        F.round(season([9, 10, 11]) * 96, 2).alias("Autumn_kwh_day"),
        F.round(F.max(kwh) / F.avg(kwh), 1).alias("Peak_to_Average"),
        F.round(F.max(kwh) * 4, 2).alias("Max_kw"),
    )

    day = e.groupBy("Meter", "date").agg(
        F.sum(kwh).alias("total"),
        F.sum(F.when(period != "off-peak", kwh)).alias("not_offpeak"),
    )

    days = day.groupBy("Meter").agg(
        F.round(F.avg("total"), 2).alias("kwh_day"),
        F.round(F.avg("not_offpeak"), 2).alias("Not_offpeak_kwh_day"),
    )

    return _add_groups(slots.join(days, "Meter")).orderBy("Meter")


def _add_groups(features: DataFrame) -> DataFrame:
    off, peak, kwh = F.col("Offpeak_pct"), F.col("Peak_pct"), F.col("kwh_year")

    timing = F.when(off >= 45, "Night-Heavy") \
        .when(peak >= 24, "Peak-Heavy") \
        .otherwise("Mixed")
    size = F.when(kwh >= 3000, "High") \
        .when(kwh < 2000, "Low") \
        .otherwise("Medium")
    shape = F.when(F.col("Peak_to_Average") >= 18, "Peaky").otherwise("Flat")

    return features \
        .withColumn("Timing_Group", timing) \
        .withColumn("Size_Group", size) \
        .withColumn("Shape_Group", shape)


def plot_daily_profiles(readings: DataFrame, path: Path) -> None:
    """Plot the average daily load curve (kW) for every meter."""
    prof = readings \
        .groupBy("Meter", "minute_of_day") \
        .agg((F.avg("kwh") * 4).alias("kw")) \
        .orderBy("Meter", "minute_of_day") \
        .toPandas()
    prof["hour"] = prof["minute_of_day"] / 60

    meters = sorted(prof["Meter"].unique())
    cols = 4
    rows = -(-len(meters) // cols)

    fig, axes = plt.subplots(rows, cols, figsize=(14, 8), sharex=True, sharey=True)
    for ax, (meter, d) in zip(axes.flat, prof.groupby("Meter")):
        ax.axvspan(10.5, 13, color="lightgrey")
        ax.axvspan(19.5, 21, color="lightgrey")
        ax.plot(d.hour, d.kw)
        ax.set_title(meter)
        ax.set_xticks(range(0, 25, 3))
        ax.tick_params(labelbottom=True, labelleft=True)
    for ax in list(axes.flat)[len(meters):]:
        ax.axis("off")

    fig.supxlabel("Time of Day")
    fig.supylabel("Electricity Used (kW)")
    fig.suptitle("Average Daily Use of Electricity Per House (grey = peak hours)")
    fig.tight_layout()
    fig.savefig(path)
    print("Saved", path)


def _simulate_battery(
    load: list, period: list, reserve: list, usable_kwh: float, strategy: str
) -> tuple[np.ndarray, float, float]:
    """Simulate one battery over the whole series (15-min steps)."""
    soc = 0.0
    grid = np.empty(len(load))
    delivered = 0.0

    for i, (l, p) in enumerate(zip(load, period)):
        if p == "off-peak":
            charge = min(STEP_KWH, (usable_kwh - soc) / ETA)
            soc += charge * ETA
            grid[i] = l + charge
        else:
            available = soc
            if strategy == "peak_priority" and p == "mid-peak":
                available = max(0.0, soc - reserve[i])
            out = min(l, STEP_KWH, available * ETA)
            soc -= out / ETA
            delivered += out
            grid[i] = l - out

    return grid, delivered, soc


def _battery_scenarios(pdf: pd.DataFrame) -> pd.DataFrame:
    """Run all capacities and strategies for one meter (used by applyInPandas)."""
    pdf = pdf.sort_values("interval_start").reset_index(drop=True)
    load = pdf["kwh"].to_numpy()
    price = pdf["trio_price"].to_numpy()

    need = np.where(pdf["trio_period"] == "peak", np.minimum(load, STEP_KWH) / ETA, 0.0)
    future_need = pd.Series(need[::-1]) \
        .groupby(pdf["battery_day"].to_numpy()[::-1]) \
        .cumsum() \
        .to_numpy()[::-1]
    reserve = (future_need - need).tolist()

    baseline = float((load * price).sum())
    offpeak_price = float(price[(pdf["trio_period"] == "off-peak").to_numpy()].min())
    years = len(pdf) * INTERVAL_H / 24 / 365

    rows = []
    for strategy in STRATEGIES:
        for k in range(1, MAX_MODULES + 1):
            usable = k * MODULE_KWH * USABLE_SHARE
            grid, delivered, soc_end = _simulate_battery(
                load.tolist(), pdf["trio_period"].tolist(), reserve, usable, strategy
            )
            cost = float((grid * price).sum()) - soc_end / ETA * offpeak_price
            rows.append({
                "Meter": pdf["Meter"].iloc[0],
                "strategy": strategy,
                "modules": k,
                "capacity_kwh": float(k * MODULE_KWH),
                "usable_kwh": usable,
                "baseline_eur": baseline,
                "battery_cost_eur": cost,
                "saving_eur": baseline - cost,
                "annual_saving_eur": (baseline - cost) / years,
                "discharged_kwh": delivered,
                "full_cycles": delivered / ETA / usable,
            })
    return pd.DataFrame(rows)


BATTERY_SCHEMA = """
    Meter string, strategy string, modules int, capacity_kwh double,
    usable_kwh double, baseline_eur double, battery_cost_eur double,
    saving_eur double, annual_saving_eur double, discharged_kwh double,
    full_cycles double
"""


def simulate_battery_sizes(readings: DataFrame) -> DataFrame:
    """Annual saving vs. Tri-Horária baseline for every battery size and strategy."""
    battery_day = F.to_date(F.col("interval_start") - F.expr("INTERVAL 8 HOURS"))
    sizes = readings \
        .withColumn("battery_day", battery_day) \
        .select("Meter", "interval_start", "battery_day", "kwh", "trio_period", "trio_price") \
        .groupBy("Meter") \
        .applyInPandas(_battery_scenarios, schema=BATTERY_SCHEMA)
    return _add_battery_economics(sizes)


def _add_battery_economics(sizes: DataFrame) -> DataFrame:
    """Capital cost, payback period and marginal effects of one extra module."""
    w = Window.partitionBy("Meter", "strategy").orderBy("modules")
    saving = F.col("annual_saving_eur")
    capex = F.lit(INVERTER_EUR) + F.col("modules") * F.lit(MODULE_EUR)
    payback = F.when(saving > 0, capex / saving)

    return sizes \
        .withColumn("capex_eur", capex) \
        .withColumn("payback_years", payback) \
        .withColumn("marginal_saving_eur", saving - F.coalesce(F.lag(saving).over(w), F.lit(0.0))) \
        .withColumn("next_payback_years", F.lead("payback_years").over(w)) \
        .withColumn(
            "lifetime_net_eur",
            saving * LIFETIME_YEARS - F.col("capex_eur")
        ) \
        .withColumn("viable", F.col("payback_years") <= LIFETIME_YEARS) \
        .orderBy("Meter", "strategy", "modules")


def battery_recommendation(sizes: DataFrame) -> DataFrame:
    """Per meter and strategy:

    - saturation capacity: the first size where adding one more module no
      longer reduces the payback period
    - optimal capacity: the size with the minimum payback period
    """
    valid = sizes.filter(F.col("payback_years").isNotNull())

    stops = valid \
        .filter(F.col("next_payback_years").isNull() | (F.col("next_payback_years") >= F.col("payback_years"))) \
        .groupBy("Meter", "strategy") \
        .agg(F.min("capacity_kwh").alias("saturation_kwh"))

    best = Window.partitionBy("Meter", "strategy").orderBy("payback_years", "modules")
    optimum = valid \
        .withColumn("rank", F.row_number().over(best)) \
        .filter(F.col("rank") == 1) \
        .select(
            "Meter", "strategy",
            F.col("capacity_kwh").alias("optimal_kwh"),
            F.round("baseline_eur", 2).alias("baseline_eur"),
            F.round("annual_saving_eur", 2).alias("annual_saving_eur"),
            F.round(F.col("annual_saving_eur") / F.col("baseline_eur") * 100, 1).alias("saving_pct"),
            F.col("capex_eur"),
            F.round("payback_years", 1).alias("payback_years"),
            F.round("lifetime_net_eur", 2).alias("lifetime_net_eur"),
            "viable",
        )

    return stops.join(optimum, ["Meter", "strategy"]).orderBy("strategy", "Meter")


STRATEGY_STYLE = {
    "greedy": ("#2a78d6", "Rule-based (discharge whenever not off-peak)"),
    "peak_priority": ("#eb6834", "Peak-priority (keeps charge for peak hours, needs foresight)"),
}
INK, INK_2, MUTED, GRID = "#0b0b0b", "#52514e", "#9a9893", "#e4e2dc"
BLUE_RAMP = ["#0d366b", "#184f95", "#256abf", "#3987e5", "#6da7ec", "#9ec5f4", "#cde2fb"]


def _style_axis(ax) -> None:
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(MUTED)
    ax.tick_params(colors=INK_2, labelsize=8)


def _meters_by_payback(sizes: pd.DataFrame) -> list[str]:
    """Meters ordered from the shortest to the longest achievable payback."""
    return sizes.groupby("Meter")["payback_years"].min().sort_values().index.tolist()


def plot_battery_economics(sizes: pd.DataFrame, path: Path, max_kwh: float = 25) -> None:
    """Capital cost vs. saving over the battery lifetime, per meter and size."""
    meters = _meters_by_payback(sizes)
    sizes = sizes[sizes["capacity_kwh"] <= max_kwh]
    cols = 4
    rows = -(-len(meters) // cols)
    fig, axes = plt.subplots(rows, cols, figsize=(16, 3.6 * rows), sharex=True, sharey=True)

    for ax, meter in zip(axes.flat, meters):
        d = sizes[sizes["Meter"] == meter]
        cost = d[d["strategy"] == STRATEGIES[0]].sort_values("capacity_kwh")
        ax.plot(cost.capacity_kwh, cost.capex_eur, color=MUTED, linewidth=2)

        best_saving = d.groupby("capacity_kwh")["annual_saving_eur"].max() * LIFETIME_YEARS
        ax.fill_between(best_saving.index, best_saving.values, cost.capex_eur.values,
                        color="#e34948", alpha=0.08, linewidth=0)

        for strategy, (color, _) in STRATEGY_STYLE.items():
            s = d[d["strategy"] == strategy].sort_values("capacity_kwh")
            ax.plot(s.capacity_kwh, s.annual_saving_eur * LIFETIME_YEARS, color=color, linewidth=2)

        best = d.loc[d["payback_years"].idxmin()]
        ax.plot(best.capacity_kwh, best.annual_saving_eur * LIFETIME_YEARS, "o", markersize=8,
                color=STRATEGY_STYLE[best.strategy][0], markeredgecolor="white", markeredgewidth=2)
        ax.set_title(meter, loc="left", fontsize=11, color=INK, fontweight="bold")
        ax.text(0.02, 0.97,
                f"best: {best.capacity_kwh:.0f} kWh → payback {best.payback_years:.1f} yr\n"
                f"recovers {best.annual_saving_eur * LIFETIME_YEARS / best.capex_eur:.0%} of cost",
                transform=ax.transAxes, va="top", fontsize=8, color=INK_2)
        _style_axis(ax)
        ax.set_xticks(cost.capacity_kwh)
        ax.tick_params(labelbottom=True, labelleft=True)
        ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:,.0f} €"))

    # Use the free panel as legend and reading guide
    spare = list(axes.flat)[len(meters):]
    for ax in spare:
        ax.axis("off")
    legend_ax = spare[0] if spare else axes.flat[-1]
    handles = [plt.Line2D([], [], color=MUTED, linewidth=2)] + \
              [plt.Line2D([], [], color=c, linewidth=2) for c, _ in STRATEGY_STYLE.values()] + \
              [plt.Rectangle((0, 0), 1, 1, color="#e34948", alpha=0.15)]
    labels = [f"Capital cost ({INVERTER_EUR:,} € + {MODULE_EUR} € per module)"] + \
             [f"{LIFETIME_YEARS}-year saving, " + label.split(" (")[0].lower()
              for _, label in STRATEGY_STYLE.values()] + \
             ["Shortfall: cost not recovered"]
    legend_ax.legend(handles, labels, loc="upper left", frameon=False, fontsize=9)
    legend_ax.text(0, 0.45,
                   "A battery pays off where a saving line\n"
                   "reaches the grey cost line.\n"
                   "Dot = size with the shortest payback.\n"
                   "Panels sorted from best to worst case.\n"
                   f"Above {max_kwh:.0f} kWh savings stay flat,\n"
                   "only the cost keeps rising.",
                   transform=legend_ax.transAxes, va="top", fontsize=9, color=INK_2)

    fig.supxlabel("Battery capacity (kWh)", color=INK_2)
    fig.suptitle(
        f"No battery recovers its cost within its {LIFETIME_YEARS}-year lifetime – "
        "savings flatten out while cost keeps growing",
        fontsize=14, color=INK, x=0.01, ha="left")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print("Saved", path)


def plot_payback_heatmap(sizes: pd.DataFrame, path: Path, cap_years: int = 60) -> None:
    """Payback period for every meter x capacity, one panel per strategy."""
    from matplotlib.colors import LinearSegmentedColormap, Normalize

    meters = _meters_by_payback(sizes)
    cmap = LinearSegmentedColormap.from_list("payback", BLUE_RAMP)
    norm = Normalize(vmin=LIFETIME_YEARS, vmax=cap_years)

    fig, axes = plt.subplots(1, len(STRATEGIES), figsize=(16, 0.5 * len(meters) + 2.2), sharey=True)
    for ax, strategy in zip(axes, STRATEGIES):
        grid = sizes[sizes["strategy"] == strategy] \
            .pivot(index="Meter", columns="capacity_kwh", values="payback_years") \
            .loc[meters]
        values = grid.to_numpy(dtype=float)
        im = ax.imshow(np.clip(np.nan_to_num(values, nan=cap_years), None, cap_years),
                       cmap=cmap, norm=norm, aspect="auto")

        for r in range(values.shape[0]):
            for c in range(values.shape[1]):
                v = values[r, c]
                text = "–" if np.isnan(v) else (f">{cap_years}" if v > cap_years else f"{v:.0f}")
                dark = not np.isnan(v) and v < (LIFETIME_YEARS + cap_years) / 2.2
                ax.text(c, r, text, ha="center", va="center", fontsize=8,
                        color="white" if dark else INK)
            best = np.nanargmin(values[r]) if not np.all(np.isnan(values[r])) else None
            if best is not None:
                ax.add_patch(plt.Rectangle((best - 0.5, r - 0.5), 1, 1, fill=False,
                                           edgecolor=INK, linewidth=2))

        ax.set_xticks(range(len(grid.columns)), [f"{c:.0f}" for c in grid.columns])
        ax.set_yticks(range(len(meters)), meters)
        ax.set_xticks(np.arange(-0.5, len(grid.columns)), minor=True)
        ax.set_yticks(np.arange(-0.5, len(meters)), minor=True)
        ax.grid(which="minor", color="white", linewidth=2)
        ax.tick_params(which="both", length=0, colors=INK_2, labelsize=9)
        for spine in ax.spines.values():
            spine.set_visible(False)
        ax.set_xlabel("Battery capacity (kWh)", color=INK_2)
        ax.set_title(STRATEGY_STYLE[strategy][1], loc="left", fontsize=10, color=INK)

    bar = fig.colorbar(im, ax=axes, shrink=0.8, pad=0.015)
    bar.set_label(f"Payback (years) – darker = faster; {LIFETIME_YEARS} = battery lifetime", color=INK_2)
    bar.outline.set_visible(False)
    fig.suptitle(
        "Payback period in years per customer and battery size "
        f"(framed = shortest; nothing reaches the {LIFETIME_YEARS}-year lifetime)",
        fontsize=13, color=INK, x=0.01, ha="left")
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print("Saved", path)


def plot_battery_recommendation(sizes: pd.DataFrame, path: Path) -> None:
    """Share of the investment recovered over the lifetime at the best size."""
    meters = _meters_by_payback(sizes)[::-1]          # best case on top
    best = sizes.loc[sizes.groupby(["Meter", "strategy"])["payback_years"].idxmin()] \
        .set_index(["Meter", "strategy"])

    fig, ax = plt.subplots(figsize=(11, 0.55 * len(meters) + 1.8))
    height = 0.36
    for i, strategy in enumerate(STRATEGIES):
        color, label = STRATEGY_STYLE[strategy]
        offset = (0.5 - i) * height
        for y, meter in enumerate(meters):
            row = best.loc[(meter, strategy)]
            share = row.annual_saving_eur * LIFETIME_YEARS / row.capex_eur * 100
            ax.barh(y + offset, share, height=height - 0.04, color=color,
                    label=label if y == 0 else None)
            ax.text(share + 1, y + offset,
                    f"{share:.0f}%  ·  {row.capacity_kwh:.0f} kWh  ·  {row.payback_years:.0f} yr",
                    va="center", fontsize=8, color=INK_2)

    ax.axvline(100, color=INK, linewidth=1.5)
    ax.text(100, len(meters) - 0.4, " break-even", va="bottom", fontsize=9, color=INK)
    ax.set_yticks(range(len(meters)), meters)
    ax.set_xlim(0, 115)
    ax.set_ylim(-0.6, len(meters) - 0.1)
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.set_xlabel(f"Share of the battery cost recovered by savings over {LIFETIME_YEARS} years "
                  "(at the size with the shortest payback)", color=INK_2)
    _style_axis(ax)
    ax.grid(axis="y", visible=False)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.legend(loc="upper center", bbox_to_anchor=(0.45, -0.1), ncol=2, frameon=False, fontsize=9)
    fig.suptitle("Even the best battery size recovers at most "
                 f"{(best.annual_saving_eur * LIFETIME_YEARS / best.capex_eur).max():.0%} "
                 "of its cost before end of life",
                 fontsize=13, color=INK, x=0.01, ha="left")
    ax.set_title("Label: share recovered · best size · payback period", loc="left",
                 fontsize=9, color=INK_2)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print("Saved", path)


if __name__ == "__main__":
    import os 
    if not os.path.exists(Path(__file__).parents[1] / "output/"):
        os.mkdir("output")

    readings = load_dataset()
    calc_readings = calculate_baseline_prices(readings)
    calc_readings.show(10, truncate=False)

    output_path = Path(__file__).parents[1] / "output"
    output_path.mkdir(exist_ok=True)

    features = characterize_consumption_patterns(readings)
    features.show(10, truncate=False)
    features.toPandas().to_csv(output_path / "Customers_Patterns.csv", index=False)

    plot_daily_profiles(readings, output_path / "Customers_Daily_Patterns.png")

    # Objective 2 - Battery sizing (contracted tariff: Tri-Horária)
    sizes = simulate_battery_sizes(readings).cache()
    sizes_pdf = sizes.toPandas()
    sizes_pdf.to_csv(output_path / "Battery_Sizing.csv", index=False)

    recommendation = battery_recommendation(sizes)
    recommendation.show(2 * 11, truncate=False)
    recommendation.toPandas().to_csv(output_path / "Battery_Recommendation.csv", index=False)

    plot_battery_economics(sizes_pdf, output_path / "Battery_Cost_vs_Saving.png")
    plot_payback_heatmap(sizes_pdf, output_path / "Battery_Payback_Heatmap.png")
    plot_battery_recommendation(sizes_pdf, output_path / "Battery_Recommendation.png")