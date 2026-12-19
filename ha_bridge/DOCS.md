# Omnismith Bridge

This add-on sends selected Home Assistant data to an Omnismith project. It only reads Home Assistant. It never changes anything in your home.

## What the add-on sends

The add-on creates three templates in your project. Each template has a name that starts with "HA".

- **HA site**: one record for this Home Assistant installation.
- **HA device**: one record for each device that owns a selected entity.
- **HA entity**: one record for each selected entity.

It writes the data in these ways:

- A numeric value (a temperature, for example) becomes a metric series. The add-on writes a point for each change, at the time of the change. A short burst of changes gives about one point for each `min_point_gap`, and at most two points in one gap. The add-on keeps the last value of the burst. When the value does not change, the add-on repeats it once for each `sample_interval`.
- An on/off value (a switch or a motion sensor, for example) becomes a metric series of 0 and 1. The add-on writes one point for each change. It also repeats the current value each hour.
- A state with text (the mode of a thermostat, for example) becomes a value of the record. The add-on writes it when it changes.
- An entity that stays unavailable for 5 minutes or more gets the value "available = false". The value goes back to true when the entity comes back.

The add-on keeps every write on disk until Omnismith accepts it. When the internet link is down, the data waits and goes out later with its original times. This also holds at the start: after a power cut, the add-on can start before the internet link works. It then reads Home Assistant at once and keeps the data on disk. It sends the data when Omnismith answers again.

## Selection of entities

By default the add-on selects the entities of these domains: `sensor`, `binary_sensor`, `switch`, `climate`, `input_boolean`, `input_number`, `light`, `cover`, `lock`, `water_heater` and `fan`. It skips disabled entities and entities with a diagnostic or configuration category. It selects a sensor only when the sensor has a numeric state, a state class or the device class enum.

Use the options `include` and `exclude` to change the selection. A pattern uses `*` and `?` as wildcards and matches the entity ID. The rules apply in this order:

1. The add-on never sends the domains `person`, `device_tracker` and `zone`. It never sends GPS attributes. No pattern changes this rule.
2. An `exclude` pattern removes the entity.
3. An `include` pattern adds the entity.
4. The default selection adds the entity.

At start the add-on writes one line to the log with the number of selected entities and a low and a high estimate of the metric points for 30 days. The low estimate is for values that do not change. The high estimate is for values that change all the time.

## Options

- `omnismith_token`: the access token of your Omnismith project. Required.
- `project_id`: the ID of the Omnismith project. Required.
- `base_url`: the address of the Omnismith API. The default is `https://api.omnismith.io/v1`.
- `site_name`: the name of the site in Omnismith. When empty, the add-on uses the location name of Home Assistant.
- `include`: the list of patterns to add to the default selection.
- `exclude`: the list of patterns to remove from the selection.
- `sample_interval`: the time in seconds between two repeats of a numeric value that does not change. From 60 to 3600. The default is 300.
- `min_point_gap`: the time in seconds that the add-on waits between two points of one numeric value. A short burst of changes gives about one point for each gap. From 0 to 600. 0 writes each change. The default is 10.
- `flush_interval`: the time in seconds between two sends to Omnismith. From 10 to 600. The default is 60.
- `log_level`: one of `debug`, `info`, `warning` and `error`. The default is `info`.

## Health of the add-on

The record "HA site" shows the health of the add-on:

- `ha_last_seen_at`: the time of the last heartbeat. The add-on writes it each 10 minutes, but only after it could send data to Omnismith.
- `ha_queue_depth`: the number of writes that wait in the queue. The add-on writes this metric only when the number is not zero, and one time when it goes back to zero.
- `ha_dropped_points`: the number of points that the add-on dropped. It drops a point when the queue is full or when Omnismith refuses the point. A value that is not zero needs your attention.
- `ha_last_error`: the last error of the add-on with its time. It clears after one hour without an error.
- `ha_version` and `ha_addon_version`: the version of Home Assistant and of this add-on.

## Alert when a site goes offline

Omnismith can alert you when a site stops sending data. This works even when Home Assistant on the site is down, because the alert runs in the cloud.

1. In Omnismith, open the template "HA site" and add an automation.
2. Select the trigger "no change within".
3. Select the attribute `ha_last_seen_at` and a time, for example 30 minutes.
4. Add a notification action, for example a message to a channel.

The add-on changes `ha_last_seen_at` each 10 minutes. When the value does not change for 30 minutes, the site is offline or the add-on does not work.

## Updates

Turn on "Auto update" in the add-on page. Home Assistant then installs each new version without a manual step.
