# Analytics Results

The analytics script reads the Curated zone from `D:\tmp\datalake\curated\domain=iot` and registers it as the Spark SQL view `sensor_curated`.

## Queries Implemented

1. Top 5 hours with the highest number of anomalies, all sensors combined.
2. Per sensor type: global mean, min, max, standard deviation, and anomaly rate percentage.
3. Daily evolution of mean temperature and temperature anomaly count.
4. Partition pruning demonstration comparing a full scan with a filtered scan on partition columns.

## Output Files

The CSV exports are written to:

- `outputs/analytics/top_anomaly_hours.csv`
- `outputs/analytics/sensor_summary.csv`
- `outputs/analytics/temperature_daily.csv`
- `outputs/analytics/partition_pruning.csv`

## Partition Pruning Explanation

The full scan reads the whole Curated zone. The pruned scan filters on Hive-style partition columns:

```sql
WHERE sensor_type = 'temperature'
  AND year = 2026
  AND month = 5
```

Because `sensor_type`, `year`, and `month` are encoded in the directory structure, Spark can skip unrelated partitions before reading Parquet files. The timing result is exported in `outputs/analytics/partition_pruning.csv`.

## Run Results

The latest run produced the following key numeric outputs:

- Top anomaly hour: `2026-05-19 08:00:00`, with `34` detected anomalies.
- Sensor summary:
  - `humidity`: `88` observations, mean `61.66`, min `30.01`, max `94.61`, stddev `20.06`, anomaly rate `11.36%`.
  - `pressure`: `97` observations, mean `1010.98`, min `981.90`, max `1037.06`, stddev `13.36`, anomaly rate `8.25%`.
  - `temperature`: `115` observations, mean `26.74`, min `15.02`, max `44.53`, stddev `8.03`, anomaly rate `13.91%`.
- Daily temperature evolution for `2026-05-19`: `115` observations, mean temperature `26.74`, anomaly count `16`.
- Partition pruning timing:
  - Full scan: `300` rows in `0.2228` seconds.
  - Pruned scan on `sensor_type='temperature'`, `year=2026`, `month=5`: `115` rows in `0.0772` seconds.
  - Speedup: approximately `2.89x`.

The execution plan contains `PartitionFilters`, confirming that Spark applied partition pruning before scanning the Parquet files.
