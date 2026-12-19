# Changelog

## 0.2.0

- Write a numeric point on each change, at the time of the change, with the new option `min_point_gap` (default 10 seconds).
- Repeat a numeric value that does not change once for each `sample_interval`.
- Write the current numeric values at start.
- Show a low and a high estimate of the metric points.

## 0.1.0

First pilot release.

- Send sites, devices and entities of Home Assistant as records to an Omnismith project.
- Send numeric values as metric series at a fixed interval.
- Send on/off changes as 0 and 1 points.
- Keep writes on disk while the internet link is down, and send them later with their original times.
- Write the health of the add-on to the site record.
