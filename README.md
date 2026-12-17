![Logo](admin/luxtronik1.png)

# ioBroker.luxtronik1

![Number of Installations](http://iobroker.live/badges/luxtronik1-installed.svg) ![Number of Installations](http://iobroker.live/badges/luxtronik1-stable.svg) [![NPM version](http://img.shields.io/npm/v/iobroker.luxtronik1.svg)](https://www.npmjs.com/package/iobroker.luxtronik1)
[![Downloads](https://img.shields.io/npm/dm/iobroker.luxtronik1.svg)](https://www.npmjs.com/package/iobroker.luxtronik1)

[![NPM](https://nodei.co/npm/iobroker.luxtronik1.png?downloads=true)](https://nodei.co/npm/iobroker.luxtronik1/)

An ioBroker adapter for Luxtronik 1 - heatpump - controllers (i.e. Alpha Innotec, Siemens...)

Install adapter, create instance.
Install hardware: i.e. RS232 to LAN adapter to the serial interface (RS232) of the heatpumps mainbord.
Specs: serial cabe: link PINS 2, 3 and 5  (if it does not work, change pins 2 and 3)
RS232 to LAN converter: i.e. USR TCP232 – 302.
Settings serial interface : 57600/8/N/1 , Mode :TCP-Server
Reset Timeout:0

Set luxtronik - IP-adress, port and polling - intervall

Tested on luxtronik 1 and AlphaInnotec heatpump

Reads different values and stats of your heatpump (temperatures, errors, running time,...).
Controls Luxtronik 1 by setting values in the 'control' - channel. Controls the following values:

-   Hotwater - temperature setting
-   Heating - mode
-   Hot water - mode
-   Heating - curve (difference, endpoint, startingpoint, nightly reduction).
-   Hysteresis hot water
-   Hysteresis heating

Values in the 'control' - channel have to be set with ack=false to trigger an action.

## Changelog

<!--
    Placeholder for the next version (at the beginning of the line):
    ### **WORK IN PROGRESS**
-->


### **WORK IN PROGRESS**
- (copilot) Adapter requires node.js >= 22.19.0 now
- (iobroker-bot) Adapter requires node.js >= 20 now.
- (copilot) Adapter requires admin >= 7.7.22 now
- (copilot) Adapter requires js-controller >= 6.0.11 now
- (copilot) Adapter requires admin >= 7.6.17 now
- (Willi-Wunder) Connection: every request has a timeout (default 15 s), so a silent RS232-LAN converter can no longer block the adapter
- (Willi-Wunder) Connection: all requests (poll cycle and control commands) run strictly one after another with a pause of 2 s between two requests (hidden setting `requestGap`); no more overlapping connections to the converter
- (Willi-Wunder) Connection: a poll request without answer is repeated once after 10 s (hidden setting `retryDelay`); if the repetition fails too, the rest of the cycle is skipped and read again with the next poll
- (Willi-Wunder) Connection: the settings (2100, 3405, 3505, 3400, 3200) are read only every 5th poll cycle (hidden setting `settingsEvery`), the live values (1800) in every cycle; after a failed settings read they are read again in the next cycle
- (Willi-Wunder) Connection: connection problems no longer restart the whole instance, only the connection is reset
- (Willi-Wunder) Connection: a lock is only reset if no connection has been open for 30 s; before, waiting commands could kill a request that was still being sent (controller error 779 'Befehlsverarbeitung unvollständig')
- (Willi-Wunder) `info.connection` turns true only after a complete 1800 data set and false only after three failed main requests (1800) in a row or connection errors, so scripts listening to it are triggered only by real outages
- (Willi-Wunder) Commands: changing the heating curve (AbwRLs, EndpunktHK, ParaVHK, NachtAbs) or the hysteresis (HystBWs, HystHKs) sent an incomplete data set (`3401;;20`), which the controller answered with error 779. The adapter now reads the current values first and writes them back with the changed value; if the read fails nothing is written and a warning is logged
- (Willi-Wunder) Commands: set values must be numbers within the limits of the controller, anything else is rejected with a warning and not sent: hot water target 30 - 65 °C and hot water hysteresis 1 - 30 K in whole degrees, heating hysteresis 0.5 - 3 K in 0.5 steps; decimal values are rounded to tenths
- (Willi-Wunder) Commands: at start, range, step, unit and name of `control.BWs`, `control.HystBWs` and `control.HystHKs` are updated in existing installations
- (Willi-Wunder) Commands: the hot water target is repeated at most 3 times if the controller reports a different value (was: endless repetition)
- (Willi-Wunder) Log: a timeout names the request (e.g. 'Abfrage 2100') and tells whether the converter could not be reached or was connected but the Luxtronik did not answer; a first miss that is repeated successfully is only logged at debug level
- (Willi-Wunder) Log: longer outages are reported once, further messages are collected (summary every 15 minutes at most), the end is reported with its duration
- (Willi-Wunder) Log: control commands are logged with their sender ('Steuerbefehl control.BWs = 47 (von system.adapter.javascript.0)') and every data set written to the controller ('Schreibe an Luxtronik: ...'), so unexpected changes can be traced
- (Willi-Wunder) Log: no misleading warnings ('unvollständiger Datensatz ...') when the adapter is stopped during a request; removed the message 'ack is not set!' that was shown for every control command
- (Willi-Wunder) Fixed typo `adapterl` (8 places): reading a missing state threw a ReferenceError inside a callback and could crash the adapter
- (Willi-Wunder) Fixed wrong error counter for data set 3200 and wrong log texts for the hysteresis
- (Willi-Wunder) Timers are cleared on unload; an invalid port is reported instead of crashing
- (Willi-Wunder) Settings (`temperaturen.einstellungen.*`, `heizkurve.*`) are only written when the value changes. Before, the read before a set command wrote the old value again, so a confirmation that waits for this state (e.g. telegram-menu `foreignId`) reported the old value
- (Willi-Wunder) Log: a settings request (2100, 3200, 3400, 3405, 3505) without answer is only logged at debug level; a warning is logged if a settings data set could not be read for 15 minutes, and an info when it is read again. Missing answers of the live request (1800) are still warnings
- (Willi-Wunder) Settings requests without answer no longer reset the connection ("mehrfach unvollständiger Datensatz"); they are simply read again with the next cycle
- (Willi-Wunder) New states `info.timeouts_heute`, `info.timeouts_gestern` and `info.letzter_timeout` count the requests the Luxtronik did not answer
- (Willi-Wunder) Hot water target (`control.BWs`): if the Luxtronik does not answer the write command or answers incompletely, the value is now repeated up to 3 times every 10 s and a warning is logged if it still fails. Before, the value was silently dropped (an incomplete answer even raised a TypeError), so the target could stay at the old value
- (Willi-Wunder) Commands: heating curve values follow the limits of the controller: end point 20 to 70, parallel shift 5 to 35, night setback -15 to 0, return deviation -5 to 5, all in steps of 0.5; values outside are rejected with a warning and not sent; range, step and name of these states are updated at start
- (Willi-Wunder) Commands: operating modes (`control.ModusWW`, `control.ModusHeizung`) accept whole numbers 0 to 4 only; switching times (`control.SchaltzWoBW.*`) must be `hh:mm` from 00:00 to 24:00; date, weekday (0 to 6) and time (`control.Zeit.*`) are checked; invalid values and unreadable states are rejected with a warning and nothing is sent
- (Willi-Wunder) Commands: only the newest command per data point is written; a command that is still waiting for the connection is dropped when a newer one for the same data point arrives (info log: 'verworfen'), so quickly repeated commands no longer write outdated values
- (Willi-Wunder) Answer to `1800`: every line is checked (start, number of fields, numbers) before any value is written; a truncated or garbled answer, as the controller sends it while it starts up, is rejected with a readable warning instead of terminating the adapter ('undefined is not a valid state value')
- (Willi-Wunder) A value that the database refuses no longer terminates the adapter, it is only logged (once per 15 minutes per data point)
- (Willi-Wunder) `control.BWs` is only updated from the controller if the value is within the limits (30 to 65), so a 0 reported during the start of the controller no longer causes a warning
- (Willi-Wunder) Answer to `1800`: the data lines are searched by content instead of fixed positions, so start-up messages of the controller or the rest of an earlier answer in front of the echo no longer matter; the request is only closed after the closing line `1800;8` that follows the data (before, the first `1800;8` in the text ended the request too early and left the rest of the answer for the next request)
- (Willi-Wunder) Added resilience tests with a mock converter (`test/testConnectionResilience.js`)

### 0.4.2 (2024-11-08)

-   (forelleblau) testing and dependencies updated

### 0.4.1 (2024-04-18)

-   (mcm1957) Workflow has been fixed

### 0.4.0 (2024-04-18)

-   (mcm1957) Adapter requires node.js >= 18 and js-controller >= 5 now
-   (mcm1957) Dependencies have been updated

### 0.3.6

-   testing and dependencies updated

### 0.3.5

-   set ready for js-controller 4.0

### 0.3.4

-   control timer hot water added

### 0.3.3

-   data exchange optimized

### 0.3.2

-   bugfix

### 0.3.1

-   bugfixes related to js-controller update (3.3x)

### 0.3.0

-   info on temperature - settings and hysteresis - control added

### 0.2.7

-   status-info added.

### 0.2.6

-   input-data and timers (Eingänge & Ablaufzeiten) added.

### 0.2.5

-   outlet-data added by @pingus01.

### 0.2.4

-   comm-errors fixed, 'control'-values are updated now.

### 0.2.3

-   adapter - restart in case of connection - problems added.

### 0.2.2

-   .npmignore and .gitignore added, small bugfix.

### 0.2.1

-   Readme / License update.

### 0.2.0

-   missing temperature values added, displays now all available temperature values.

### 0.1.0

-   error-handling on communication errors optimized, adapter restart in case of multiple communication errors.

### 0.0.7

-   error-handling on connections added.

### 0.0.6

-   diminished risk of multiple connection, small bugfixes

### 0.0.5

-   controls hotwater-temperature, heating- & hotwater - mode and heating-curve setting.

### 0.0.4

-   error - handling optimized

### 0.0.3

-   Reads mode heating, water and heating-curve

### 0.0.2

-   First published version

### 0.0.1

-   In development stage

[Older changelogs can be found there](CHANGELOG_OLD.md)

## License

The MIT License (MIT)

Copyright (c) 2024-2026 iobroker-community-adapters <mailto:iobroker-community-adapters@gmx.de>
Copyright (c) 2018-2023 forelleblau marceladam@gmx.ch

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.
