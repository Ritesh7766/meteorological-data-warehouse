# Finding the Nearest Forecast Grid Point

Open-Meteo returns weather forecasts at model grid coordinates, which may differ from the requested city coordinates. To enrich city-level forecasts, we first need to find the nearest available forecast point for each city.

**Input:** `dim_city` and `silver_hourly_forecast`  
**Output:** A city-to-grid mapping, joined back to hourly weather records.

![Animated comparison of nearest-distance strategies](nearest_distance.svg)

## 1. Brute force

Cross join every city with every hourly forecast row, calculate the Haversine distance, and retain the rows with the smallest distance per city using `RANK()`.

```python
result = city.crossJoin(fc)
# Calculate haversine_km for each city–forecast pair.
```

This is straightforward, but repeats the same distance calculation for every hour and forecast revision at a given coordinate.

## 2. Distinct coordinates, then join

Distance depends on location, not forecast time. Separate spatial matching from weather enrichment.

```python
locs = fc.select(
    F.col("latitude").alias("fc_lat"),
    F.col("longitude").alias("fc_lon"),
).distinct()

candidates = city.crossJoin(F.broadcast(locs))
```

Calculate Haversine distance for each candidate, group by city and use `min_by` to select the closest coordinate. Join the resulting mapping back to the hourly forecasts on latitude and longitude.

This removes repeated distance calculations, but every city is still compared with every distinct grid point.

## 3. H3 spatial join

Use H3 to limit the search to nearby grid points instead of comparing every possible pair.

**Resolution:** 5 · **Ring radius:** 1

### Index and expand forecast points

```python
locs_c = locs.withColumn(
    "nbr",
    F.explode(F.expr(
        "h3_kring(h3_longlatash3(fc_lon, fc_lat, 5), 1)"
    )),
)
```

A forecast point is indexed into its home hexagon and expanded into its neighboring cells (normally seven cells including itself). This allows matching across cell boundaries.

### Index cities and broadcast join

```python
city_c = city.withColumn(
    "cell", F.expr("h3_longlatash3(longitude, latitude, 5)")
)

candidates = city_c.join(
    F.broadcast(locs_c), city_c.cell == locs_c.nbr, "inner"
)
```

Cities are not expanded. The join matches cell IDs rather than forming a Cartesian product. Broadcasting the expanded coordinate table avoids a shuffle for this join when it fits in memory; subsequent aggregation may still shuffle.

### Select the nearest candidate

```python
nearest = (
    candidates.withColumn(
        "distance_km",
        F.expr("st_distancesphere(st_point(longitude, latitude), "
               "st_point(fc_lon, fc_lat)) / 1000.0"),
    )
    .groupBy("name", "country", "latitude", "longitude")
    .agg(F.min_by(
        F.struct("distance_km", "fc_lat", "fc_lon"),
        "distance_km",
    ).alias("best"))
)
```

H3 selects candidates; spherical distance selects the winner. Join the selected coordinates back to the hourly forecast table to attach weather data.

## Comparison

| Approach | Distance calculations | Trade-off |
|---|---|---|
| Brute force | C × R | Repeats work across hourly records |
| Distinct coordinates | C × P | Removes repetition, but still searches all points |
| H3 spatial join | Sum of candidates per city | Searches locally; depends on point density |

C = cities, R = forecast rows, P = distinct forecast coordinates. These are distance-evaluation counts, not measured execution times.

**Why H3?** The expanded lookup table has at most roughly 7 × P entries for a one-ring search, while distance calculations are restricted to matching cells. Seven cells does not mean seven candidate points.

**Limitation:** A fixed one-ring search finds the nearest point among matched candidates, not necessarily the global nearest point. Sparse coverage may require a larger ring or a fallback search. H3 cells and their physical dimensions vary geographically.

The original [notebook](nearest_distance.ipynb) contains the PySpark experiments and [interactive globe](h3_spatial_join_on_3d_earth.html).
