# ha-bridge

A Home Assistant add-on that sends the state of your home to an [Omnismith](https://omnismith.io) project.

Home Assistant runs your home locally. Omnismith keeps the history, shows it from anywhere and sends alerts. ha-bridge connects the two. It suits sites that you do not visit every day: a rental flat, an office, a server room or a small warehouse.

> **Status: pilot.** The add-on is in early testing. Its data model and options can change.

## Features

- **No manual schema.** ha-bridge creates its templates and attributes in your project. It builds one record per site, per device and per entity from the Home Assistant registries.
- **Time series.** Temperatures, humidity, power and other numeric sensors become metric series. On/off states (motion, doors, relays, connectivity) become 0/1 series, with every change.
- **Change history.** Rare states, such as the mode of a thermostat, are record values with a change history.
- **Works offline.** When the site loses internet, ha-bridge keeps the data on disk and sends it later with the original times.
- **Health in Omnismith.** The site record shows when ha-bridge last reported, its queue and its errors. An Omnismith automation can alert you when a site goes offline.
- **Private by default.** ha-bridge never sends people, device trackers, zones or GPS coordinates. It only reads Home Assistant. It never changes anything in your home.

## How it works

1. ha-bridge connects to Home Assistant through the Supervisor and reads the areas, devices, entities and their states.
2. It selects the entities to send: by default, sensors, binary sensors, switches, climate and similar domains. You can add or remove entities with patterns.
3. It creates the missing records in Omnismith and then follows state changes in real time.
4. It writes numeric values when they change (about one point each 10 seconds by default for a value that changes all the time) and on/off changes as they happen.
5. Every write goes through a queue on disk. A restart or an internet outage loses no data while the queue has room.

In Omnismith you then build dashboards, share the project with your team or clients, and add alerts such as "a temperature is above its limit" or "the site sent no data for 30 minutes".

## Installation

You need Home Assistant OS or a Supervised installation, and an Omnismith project with an access token.

1. In Home Assistant, open **Settings → Apps → App store**. Older versions of Home Assistant call these **Add-ons** and **Add-on store**.
2. Open the menu (⋮) → **Repositories** and add `https://github.com/omnismith-apps/ha-bridge`.
3. Reload the store page and install **Omnismith Bridge**.
4. On the **Configuration** tab, enter your access token and project id.
5. Start the add-on. Turn on **Auto update** if you want new versions without manual steps.

The add-on documentation in Home Assistant describes every option.

### If the store says that the Supervisor has no internet connection

The Supervisor checks its connection with a request to `checkonline.home-assistant.io`. Some networks block this address, although the rest of the internet works. Then the store refuses to add a repository with "no supervisor internet connection". To check, run these commands in the Terminal app:

```bash
curl -sS -m 10 -o /dev/null -w '%{http_code}\n' https://checkonline.home-assistant.io/online.txt
```

```bash
curl -sS -m 10 -o /dev/null -w '%{http_code}\n' https://ghcr.io/v2/
```

If only the first command fails, tell the Supervisor to ignore its connection check:

```bash
ha jobs options --ignore-conditions internet_system --ignore-conditions internet_host
```

`ha jobs reset` restores the default.

## Run outside the add-on

The same binary runs next to any Home Assistant installation with a long-lived access token. Copy `.env.example` to `.env`, fill it, and run:

```bash
make run ARGS="run"
```

## License

MIT
