# Data dictionary: table `earthquakes` (data/output.db)

| column        | type                | meaning                                                   | example                          | missing allowed   |
|:--------------|:--------------------|:----------------------------------------------------------|:---------------------------------|:------------------|
| event_id      | str                 | Unique USGS event id (primary key)                        | us7000tulr                       | No                |
| event_time    | datetime64[us, UTC] | Time of the earthquake, UTC (ISO 8601 text in SQLite)     | 2026-11-01 00:49:13.121000+00:00 | No                |
| mag           | float64             | Magnitude                                                 | 4.0                              | No                |
| mag_type      | str                 | Method used to calculate the magnitude (mb, mww, ml, ...) | mb                               | No                |
| mag_bin       | int64               | Whole part of the magnitude (NumPy floor)                 | 4                                | No                |
| energy_joules | float64             | Released energy, 10^(1.5*mag + 4.8) J (NumPy)             | 63095734448.019424               | No                |
| depth_km      | float64             | Depth of the hypocenter, km                               | 10.0                             | No                |
| depth_class   | str                 | shallow < 70 km, intermediate 70-300 km, deep > 300 km    | shallow                          | No                |
| latitude      | float64             | Latitude of the epicenter                                 | 28.113                           | No                |
| longitude     | float64             | Longitude of the epicenter                                | 51.5621                          | No                |
| place         | str                 | Text description of the location from USGS                | 118 km SE of Bushehr, Iran       | Yes               |
| region        | str                 | Normalized region / country taken from place              | Iran                             | No                |
| event_type    | str                 | Type of seismic event                                     | earthquake                       | No                |
| status        | str                 | reviewed by a seismologist or automatic                   | reviewed                         | No                |
| alert         | str                 | PAGER alert level; none = no alert issued                 | none                             | No                |
| tsunami       | int64               | 1 if a tsunami bulletin was issued                        | 0                                | No                |
| sig           | int64               | USGS significance score                                   | 246                              | No                |
| felt          | int64               | Number of 'Did you feel it?' reports (0 if none)          | 0                                | No                |
| net           | str                 | Seismic network that provided the data                    | US                               | No                |
| nst           | int64               | Number of seismic stations used                           | 23                               | No                |
| gap           | float64             | Largest azimuthal gap between stations, degrees           | 90.0                             | No                |
| dmin          | float64             | Distance to the nearest station, degrees                  | 5.219                            | No                |
| rms           | float64             | Travel time residual, seconds                             | 0.43                             | No                |
