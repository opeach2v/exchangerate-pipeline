from airflow.sdk import DAG, Param, get_current_context, task


with DAG(
    "exchangerate-backfill",
    schedule=None,
    max_active_runs=1,
    is_paused_upon_creation=False,
    params={
        "start_date": Param("2026-04-01", type="string", format="date"),
        "end_date": Param("2026-12-20", type="string", format="date"),
    },
) as dag:
    @task
    def fill_daily_reference_rates():
        from exchange.backfill import backfill_daily, parse_dates

        params = get_current_context()["params"]
        start, end = parse_dates(params["start_date"], params["end_date"])
        return backfill_daily(start, end)

    fill_daily_reference_rates()
