/**
 * luxtronik1 adapter
 */

/* jshint -W097 */ // jshint strict:false
/*jslint node: true */
'use strict';

const utils = require('@iobroker/adapter-core'); // Get common adapter utils
let adapter;
var deviceIpAdress;
var port;
var net = require('node:net');
var datastring = "";
var data1800array = [];
var data1100error = 0;
var data1800error = 0;
var data2100error = 0;
var data3405error = 0;
var data3505error = 0;
var data3200error = 0;
var data3400error = 0;
var temperaturen = []; //1100
var eingaenge = []; //1200
var ausgaenge = []; //1300
var ablaufzeiten = []; //1400
var betriebsstunden = [];
var fehlerspeicher = [];
var abschaltungen = [];
var anlstat = [];
var modus = ['AUTO', 'ZWE', 'Party', 'Ferien', 'Aus', 'Aus'];
var data3400array = [];
var data2100array = [];
var data3201array = ['3201', '8']; //BW-Sperre alle Tage
var data2701array = ['2701', '7']; //Datum und Zeit
var hkdata;
var instance;
var errorcount;
var schaltzbwblock = false;
var zeitblock = false;
var clientconnection = false;
var hkfunction = false;
var hystfunction = false;
var pollfunction = false;
var warteauf = "";
var clientconnectionerror = 0;
var lastsetbws;
var bwretry = 0; // retries of the hot water target command (limited)

let polling;

// --- connection handling ---------------------------------------------------
let unloaded = false;
let activeSocket = null;
let pollQueue = [];
let runnerTimer = null;
const timers = new Set();

// setTimeout that is tracked (cleared on unload) and never throws uncaught
function later(fn, ms) {
  const t = setTimeout(function() {
    timers.delete(t);
    if (unloaded) return;
    try {
      fn();
    } catch (e) {
      adapter.log.warn('Timer-Fehler: ' + e);
    }
  }, ms);
  timers.add(t);
  return t;
}

// ---- statistics of unanswered requests and quiet handling of the settings requests ----
const SETTINGS_REQUESTS = ['2100', '3200', '3400', '3405', '3505'];
const SETTINGS_WARN_MIN = 15; // warn when a settings data set could not be read for so many minutes
const settingsMissSince = {}; // first unanswered request of a settings data set (0 = last read was fine)
const settingsWarned = {};
let timeoutsToday = 0;
let timeoutsDay = null; // day (YYYY-MM-DD) the counter belongs to

function dayString(d) {
  return d.getFullYear() + '-' + ('0' + (d.getMonth() + 1)).slice(-2) + '-' + ('0' + d.getDate()).slice(-2);
}
// move the counter of the previous day to info.timeouts_gestern at the first event / poll of a new day
function rolloverTimeouts() {
  const today = dayString(new Date());
  if (timeoutsDay === null) {
    timeoutsDay = today;
    return;
  }
  if (timeoutsDay !== today) {
    adapter.setState('info.timeouts_gestern', timeoutsToday, true);
    timeoutsToday = 0;
    timeoutsDay = today;
    adapter.setState('info.timeouts_heute', 0, true);
  }
}
function countTimeout(req) {
  rolloverTimeouts();
  timeoutsToday++;
  adapter.setState('info.timeouts_heute', timeoutsToday, true);
  const d = new Date();
  const stamp = ('0' + d.getDate()).slice(-2) + '.' + ('0' + (d.getMonth() + 1)).slice(-2) + '. ' +
    ('0' + d.getHours()).slice(-2) + ':' + ('0' + d.getMinutes()).slice(-2);
  adapter.setState('info.letzter_timeout', stamp + ' - ' + req, true);
}
function settingsMissed(req, msg) {
  if (!settingsMissSince[req]) settingsMissSince[req] = Date.now();
  const ms = Date.now() - settingsMissSince[req];
  if (!settingsWarned[req] && ms >= SETTINGS_WARN_MIN * 60000) {
    settingsWarned[req] = true;
    commWarn('Einstellungen ' + req + ' konnten seit ' + Math.round(ms / 60000) + ' Minuten nicht gelesen werden (' + msg + ')');
  } else {
    adapter.log.debug(msg);
  }
}
function settingsRead(req) {
  if (settingsWarned[req]) adapter.log.info('Einstellungen ' + req + ' werden wieder gelesen');
  settingsMissSince[req] = 0;
  settingsWarned[req] = false;
}
// create the statistics states (existing installations) and continue the counter of today after a restart
function initTimeoutStates(callback) {
  const defs = {
    'info.timeouts_heute': {name: 'Abfragen ohne Antwort heute', type: 'number', role: 'value', def: 0},
    'info.timeouts_gestern': {name: 'Abfragen ohne Antwort gestern', type: 'number', role: 'value', def: 0},
    'info.letzter_timeout': {name: 'Letzte Abfrage ohne Antwort (Zeit - Abfrage)', type: 'string', role: 'text', def: ''}
  };
  let open = Object.keys(defs).length;
  Object.keys(defs).forEach(function(id) {
    const c = Object.assign({read: true, write: false}, defs[id]);
    adapter.setObjectNotExists(id, {type: 'state', common: c, native: {}}, function() {
      if (--open === 0) {
        adapter.getState('info.timeouts_heute', function(err, st) {
          timeoutsDay = dayString(new Date());
          if (st && st.ts && dayString(new Date(st.ts)) === timeoutsDay) {
            timeoutsToday = parseInt(st.val, 10) || 0;
          } else {
            timeoutsToday = 0;
            if (st && st.ts) adapter.setState('info.timeouts_gestern', parseInt(st.val, 10) || 0, true);
            adapter.setState('info.timeouts_heute', 0, true);
          }
          if (callback) callback();
        });
      }
    });
  });
}

// Socket with idle timeout and hard limit, so a request can never hang forever
function createSocket() {
  const s = new net.Socket();
  const idle = parseInt(adapter.config.socketTimeout, 10) || 15000;
  let hadError = false;
  let connected = false;
  let timedOut = false;
  const pollFn = pollStepFn; // set if this socket belongs to a step of the poll cycle
  pollStepFn = null;
  s.setTimeout(idle);
  s.on('connect', function() {
    connected = true;
    // every data set that is written to the controller is logged (so unexpected changes can be traced).
    // Installed here because net.Socket resets its write method when connecting.
    const rawWrite = s.write;
    s.write = function(data) {
      const line = String(data).trim();
      if (/^(2101|2701|3201|3401|3406|3501|3506);/.test(line)) adapter.log.info('Schreibe an Luxtronik: ' + line);
      return rawWrite.apply(s, arguments);
    };
  });
  s.on('timeout', function() {
    timedOut = true;
    const req = 'Abfrage ' + String(warteauf).replace('callluxtronik', '') + ': ';
    const msg = connected
      ? req + 'Converter verbunden, aber keine (vollständige) Antwort der Luxtronik (Timeout ' + idle + ' ms, ' + datastring.length + ' Zeichen empfangen), Verbindung wird geschlossen'
      : req + 'Keine Verbindung zum Converter möglich (Timeout ' + idle + ' ms), Verbindung wird geschlossen';
    const reqNo = String(warteauf).replace('callluxtronik', '');
    countTimeout(reqNo);
    if (pollFn && !pollRetried) {
      adapter.log.debug(msg + ' - wird einmal wiederholt'); // first miss of a poll request: only a warning if the repetition fails too
    } else if (SETTINGS_REQUESTS.indexOf(reqNo) >= 0) {
      settingsMissed(reqNo, msg); // settings: warning only if they could not be read several cycles in a row
    } else if (outageSince) {
      adapter.log.debug(msg);
    } else {
      adapter.log.warn(msg);
    }
    s.destroy();
  });
  const hard = setTimeout(function() {
    if (!s.destroyed) {
      adapter.log.warn('Anfrage dauert zu lange, Verbindung wird geschlossen');
      s.destroy();
    }
  }, idle * 3);
  s.on('error', function() { hadError = true; });
  s.on('close', function() {
    clearTimeout(hard);
    lastCloseAt = Date.now();
    if (activeSocket === s) activeSocket = null;
    if (hadError || (timedOut && String(warteauf) === 'callluxtronik1800')) {
      // only the main request (1800) and connection errors count; a missing answer of a later request does not
      commFailures++;
      if (commFailures >= 3) {
        setConnected(false);
        if (!outageSince) {
          outageSince = Date.now();
          lastOutageSummary = outageSince;
          adapter.log.warn('Die Luxtronik antwortet nicht (mehrere Hauptabfragen in Folge ohne Antwort). Weitere Meldungen dazu erscheinen nur noch gesammelt.');
        } else if (Date.now() - lastOutageSummary >= 900000) {
          lastOutageSummary = Date.now();
          adapter.log.warn('Die Luxtronik antwortet seit ' + Math.round((Date.now() - outageSince) / 60000) + ' Minuten nicht.');
        }
      }
    }
    if (timedOut && pollFn && !pollRetried) {
      // a single missing answer is often temporary: repeat the request once before giving up on the cycle
      pollRetried = true;
      pollQueue.unshift(pollFn);
      adapter.log.debug('Abfrage wird in ' + retryDelay() + ' ms einmal wiederholt');
      scheduleRunNext(retryDelay()); // give the controller time to recover instead of asking again after the short gap
      return;
    } else if (timedOut && pollQueue.length) {
      // device is not answering: do not wait for the remaining requests of this cycle, try again with the next poll
      adapter.log.debug('Abfragezyklus abgebrochen (' + pollQueue.length + ' Abfragen übersprungen)');
      pollQueue = [];
      pollfunction = false;
      settingsAge = Infinity; // settings were not (completely) read: read them again in the next cycle
    }
    if (pollQueue.length) scheduleRunNext(requestGap());
  });
  activeSocket = s;
  return s;
}

// ---- commands that consist of several requests (read - write - read) ----------------------------
let txBusy = false;
let lastCloseAt = 0; // time the last socket was closed
let commFailures = 0; // failed main requests (1800) / connection errors since the last complete 1800 data set
let connectionState = null; // last value written to info.connection
let outageSince = 0; // start of a longer outage of the controller (0 = none); during an outage messages are collected
let lastOutageSummary = 0;
// warning that is only a debug message during an outage (otherwise the log is flooded every minute)
function commWarn(msg) {
  if (outageSince) adapter.log.debug(msg);
  else adapter.log.warn(msg);
}
// info.connection only turns false after repeated failures: a single missing answer must not make scripts
// that listen to this state jump (every change used to trigger them)
function setConnected(value) {
  if (connectionState === value) return;
  connectionState = value;
  adapter.setState('info.connection', value, true);
}
let pollStepFn = null; // poll step that is just starting (taken over by createSocket)
let pollRetried = false; // the timed out request of this poll cycle was already repeated once
// pause between two requests to the controller (ms); can be set with adapter.config.requestGap
function requestGap() {
  const g = parseInt(adapter.config.requestGap, 10);
  return g >= 0 ? g : 2000;
}
// pause before a timed out poll request is repeated (ms); can be set with adapter.config.retryDelay
function retryDelay() {
  const r = parseInt(adapter.config.retryDelay, 10);
  return r >= 0 ? r : 10000;
}
// the settings (2100, 3405, 3505, 3400, 3200) change rarely: read them only every n-th poll cycle
// (default 5); the live values (1800) are read in every cycle. Can be set with adapter.config.settingsEvery
function settingsEvery() {
  const n = parseInt(adapter.config.settingsEvery, 10);
  return n >= 1 ? n : 5;
}
let settingsAge = Infinity; // poll cycles since the settings were last requested (Infinity = read in next cycle)
// last step of a poll cycle that only reads the live values
function endLivePoll() {
  pollStepFn = null;
  pollfunction = false;
  clientconnection = false;
}
function gapPassed() {
  return Date.now() - lastCloseAt >= requestGap();
}
let lastData3400 = null; // last COMPLETE 3400 data set (heating curve), set by callluxtronik3400
let lastData2100 = null; // last COMPLETE 2100 data set (hysteresis), set by callluxtronik2100

function isBusy() {
  return clientconnection === true || activeSocket !== null || txBusy;
}

// Runs the steps one after the other. A step starts the next socket request only after the previous one
// is closed, and nothing else (poll, other commands) may use the connection in between.
function runTx(name, steps) {
  txBusy = true;
  const next = function() {
    if (unloaded) {
      txBusy = false;
      return;
    }
    if (clientconnection === true || activeSocket || !gapPassed()) { // previous request still open / pause not over
      later(next, 200);
      return;
    }
    const step = steps.shift();
    if (!step) {
      txBusy = false;
      return;
    }
    try {
      step();
    } catch (e) {
      adapter.log.warn(name + ' - Fehler: ' + e);
      steps.length = 0;
    }
    later(next, 200);
  };
  next();
}

// start a follow-up request as soon as the connection is free (instead of after a fixed time)
function whenFree(fn, ms) {
  later(function wait() {
    if (isBusy() || pollQueue.length) {
      later(wait, 500);
      return;
    }
    fn();
  }, ms);
}
// -------------------------------------------------------------------------------------------------

// A waiting poll/command may only reset the lock if it is really stale: no socket is open and no poll cycle
// is running. (Every socket has a timeout, so a healthy request always ends on its own. A shared counter that
// several waiting commands increased used to kill requests that were still running.)
let staleSince = 0;
function checkStaleLock() {
  if (activeSocket || pollQueue.length || txBusy) {
    staleSince = 0;
    return;
  }
  if (!staleSince) {
    staleSince = Date.now();
    return;
  }
  if (Date.now() - staleSince > 30000) {
    staleSince = 0;
    adapter.log.warn('Sperre ohne aktive Verbindung, wird zurückgesetzt');
    restartAdapter();
  }
}

function scheduleRunNext(ms) {
  if (runnerTimer || unloaded) return;
  runnerTimer = later(function() {
    runnerTimer = null;
    runNextPoll();
  }, ms);
}

function runNextPoll() {
  if (unloaded || pollQueue.length === 0) return;
  if (activeSocket || txBusy || !gapPassed()) { // previous request / command still running or pause not over
    scheduleRunNext(200);
    return;
  }
  pollStepFn = pollQueue.shift();
  pollStepFn();
}

function shutdown() {
  unloaded = true;
  if (polling) {
    clearInterval(polling);
    polling = null;
  }
  timers.forEach(function(t) { clearTimeout(t); });
  timers.clear();
  pollQueue = [];
  if (activeSocket) {
    try {
      // no further processing of a half-finished request while stopping
      activeSocket.removeAllListeners();
      activeSocket.on('error', function() { /* ignore */ });
      activeSocket.destroy();
    } catch (e) { /* ignore */ }
    activeSocket = null;
  }
}
// ----------------------------------------------------------------------------

// The controller may send other text in front of the echo of the request: its start-up messages after a restart
// or the rest of an earlier answer. The answer is complete when the closing line '1800;8' follows the first data line '1100;'.
function answer1800Complete(text) {
  const i = text.indexOf('1100;');
  return i >= 0 && text.indexOf('1800;8', i) >= 0;
}
// the data lines are read from fixed positions ([2] = '1100;...'): drop everything in front of the first data line
function alignLines1800(lines) {
  const i = lines.findIndex(l => l.startsWith('1100;'));
  if (i < 0) return lines;
  return i >= 2 ? lines.slice(i - 2) : new Array(2 - i).fill('').concat(lines);
}

// structure of the answer to 1800: [0] echo of the request, [1] '1800;8', [2] 1100 ... [6] 1450, [21] 1700
// (line index, expected first field, minimum number of fields, all fields numeric)
const SPEC_1800 = [[2, '1100', 14, true], [3, '1200', 8, true], [4, '1300', 15, true], [5, '1400', 31, true], [6, '1450', 11, true], [21, '1700', 5, false]];
// returns null if the answer is complete, otherwise a short reason (a garbled or truncated answer must never be processed:
// missing fields would be written as 'undefined' and terminate the adapter)
function check1800(lines) {
  for (const [idx, prefix, count, numeric] of SPEC_1800) {
    const f = String(lines[idx]).split(';');
    if (f[0] !== prefix) return 'Zeile ' + idx + ' beginnt nicht mit ' + prefix;
    if (f.length < count) return 'Zeile ' + idx + ' (' + prefix + ') hat nur ' + f.length + ' statt ' + count + ' Felder';
    if (numeric) {
      for (let k = 1; k < count; k++) {
        if (f[k].trim() === '' || !isFinite(Number(f[k]))) return 'Zeile ' + idx + ' (' + prefix + '), Feld ' + k + ' ist keine Zahl';
      }
    }
  }
  return null;
}

// a value that the database refuses must never terminate the adapter (setState returns a rejected promise)
const setStateWarned = {};
function warnSetState(id, e) {
  const now = Date.now();
  if (setStateWarned[id] && now - setStateWarned[id] < 15 * 60 * 1000) return;
  setStateWarned[id] = now;
  adapter.log.warn('Wert für ' + id + ' konnte nicht gesetzt werden: ' + (e && e.message ? e.message : e));
}
function protectSetState() {
  const original = adapter.setState;
  adapter.setState = function (id) {
    let result;
    try {
      result = original.apply(adapter, arguments);
    } catch (e) {
      warnSetState(id, e);
      return undefined;
    }
    if (result && typeof result.catch === 'function') result.catch(e => warnSetState(id, e));
    return result;
  };
}

function startAdapter(options) {
  options = options || {};
  Object.assign(options, {
    name: 'luxtronik1'
  });

  adapter = new utils.Adapter(options);
  protectSetState();


  // when adapter shuts down
  adapter.on('unload', function(callback) {
    try {
      shutdown();
      adapter.log.info('[END] Stopping luxtronik adapter...');
      adapter.setState('info.connection', false, true);
      callback();
    } catch (e) {
      adapter.log && adapter.log.warn("[END 7 catch] adapter stopped " + e);
      callback();
    }
  });

  // is called if a subscribed object changes
  adapter.on('objectChange', function(id, obj) {
    // Warning, obj can be null if it was deleted
    adapter.log.info('objectChange ' + id + ' ' + JSON.stringify(obj));
  });

  // is called if a subscribed state changes
  adapter.on('stateChange', function(id, state) {
    // Warning, state can be null if it was deleted
    try {
      adapter.log.debug('stateChange ' + id + ' ' + JSON.stringify(state));
      //adapter.log.debug("Adapter=" + adapter.toString());

      if (!id || !state || state.ack) return; // Ignore acknowledged state changes or error states
      instance = id.substring(0, adapter.namespace.length);
      adapter.log.debug("Instanz: " + instance);
      id = id.substring(adapter.namespace.length + 1); // remove instance name and id
      adapter.log.info('Steuerbefehl ' + id + ' = ' + state.val + ' (von ' + (state.from || 'unbekannt') + ')');
      state = state.val;
      adapter.log.debug("id=" + id);

      controlluxtronik(id, state);


      // you can use the ack flag to detect if it is status (true) or command (false)
      if (state && !state.ack) {
        adapter.log.debug('Steuerbefehl empfangen: ' + id);
      }
    } catch (e) {
      adapter.log.debug("Fehler Befehlsauswertung: " + e);
    }
  });



  // Some message was sent to adapter instance over message box. Used by email, pushover, text2speech, ...
  adapter.on('message', function(obj) {
    if (typeof obj === 'object' && obj.message) {
      if (obj.command === 'send') {
        // e.g. send email or pushover or whatever
        adapter.log('send command');

        // Send response in callback if required
        if (obj.callback) adapter.sendTo(obj.from, obj.command, 'Message received', obj.callback);
      }
    }
  });

  // is called when databases are connected and adapter received configuration.
  adapter.on('ready', function() {
    if (adapter.config.host) {
      adapter.log.info('[START] Starting luxtronik adapter');
      instance = adapter.namespace.toString()
      adapter.log.debug("Instanz " + instance + " gestartet");
      unloaded = false;
      commFailures = 0;
      outageSince = 0;
      settingsAge = Infinity;
      connectionState = false;
      adapter.setState('info.connection', false, true);
      main();
    } else adapter.log.warn('[START] No IP-address set');
  });

  return adapter;
} // endStartAdapter

function main() {
  // Vars
  deviceIpAdress = adapter.config.host;
  port = parseInt(adapter.config.port, 10);
  if (!(port > 0 && port < 65536)) {
    adapter.log.error('[START] Invalid port: ' + adapter.config.port);
    return;
  }


  const pollingTime = adapter.config.pollInterval || 300000;
  adapter.log.debug('[INFO] Configured polling interval: ' + pollingTime);
  adapter.log.debug('[START] Started Adapter with: ' + adapter.config.host);

  initTimeoutStates();
  pollluxtronik();

  if (!polling) {
    // tracked interval (is cleared on unload)
    polling = setInterval(function() {
      if (!unloaded) pollluxtronik();
    }, Math.max(parseInt(pollingTime, 10) || 300000, 10000));
  } // endIf

  // all states changes inside the adapters namespace are subscribed
  adapter.subscribeStates('control.*');
  updateControlObjects();

} // endMain

function pollluxtronik() {
  rolloverTimeouts();
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    adapter.log.debug("Daten werden mit nächstem Polling gelesen");
    //later(pollluxtronik, 5000);

  } else {
    clientconnectionerror = 0;
    pollfunction = true;
    // strictly sequential: next request starts only after the previous socket is closed
    pollRetried = false;
    if (settingsAge >= settingsEvery()) {
      settingsAge = 0;
      pollQueue = [callluxtronik1800, callluxtronik2100, callluxtronik3405, callluxtronik3505, callluxtronik3400, callluxtronik3200];
    } else {
      settingsAge++;
      pollQueue = [callluxtronik1800, endLivePoll];
    }
    runNextPoll();
  }
} //endPollluxtronik

// numeric set values are sent in tenths of a degree; reject anything that is not a number
const NUMERIC_CONTROLS = ["control.BWs", "control.NachtAbs", "control.ParaVHK", "control.EndpunktHK", "control.AbwRLs", "control.HystBWs", "control.HystHKs"];
// limits of the controller (manual Luxtronic / settings program): range and step of the values
const CONTROL_LIMITS = {
  "control.BWs": {min: 30, max: 65, step: 1, unit: "°C", label: "Warmwassertemperatur SOLL (30 - 65, +/-1)"}, // hot water target: whole degrees only
  "control.HystBWs": {min: 1, max: 30, step: 1, unit: "°K", label: "Hysterese Brauchwasser Soll (1 - 30, +/-1)"}, // hysteresis hot water: whole degrees only
  "control.HystHKs": {min: 0.5, max: 3, step: 0.5, unit: "°K", label: "Hysterese Heizkreis SOLL (0.5 - 3, +/-0.5)"}, // hysteresis heating (HR)
  "control.EndpunktHK": {min: 20, max: 70, step: 0.5, unit: "°C", label: "Endpunkt Heizkurve (20 - 70, +/-0.5 )"},
  "control.ParaVHK": {min: 5, max: 35, step: 0.5, unit: "°C", label: "Parallelverschiebung Heizkurve (5 - 35, +/-0.5)"},
  "control.NachtAbs": {min: -15, max: 0, step: 0.5, unit: "°C", label: "Nachtabsenkung (-15 - 0, +/-0.5)"},
  "control.AbwRLs": {min: -5, max: 5, step: 0.5, unit: "°C", label: "Soll-Abweichung Rücklauf (-5 - 5, +/-0.5)"}
};

// Existing installations keep the objects they were created with. Bring range, step, unit and name of the
// controls with known limits in line with the controller (only if something differs).
function updateControlObjects() {
  Object.keys(CONTROL_LIMITS).forEach(function(id) {
    const lim = CONTROL_LIMITS[id];
    adapter.getObject(id, function(err, obj) {
      if (err || !obj || !obj.common) return;
      const c = obj.common;
      if (c.min === lim.min && c.max === lim.max && c.step === lim.step && c.unit === lim.unit && c.name === lim.label) return;
      adapter.extendObject(id, {common: {name: lim.label, min: lim.min, max: lim.max, step: lim.step, unit: lim.unit}});
    });
  });
}
function toTenths(value, id) {
  const n = Number(value);
  if (value === null || value === "" || typeof value === "boolean" || !Number.isFinite(n)) {
    adapter.log.warn("Ungültiger Wert für " + id + ": " + value + " - Befehl wird nicht gesendet");
    return null;
  }
  const lim = CONTROL_LIMITS[id];
  if (lim) {
    const steps = n / lim.step;
    if (n < lim.min || n > lim.max || Math.abs(steps - Math.round(steps)) > 1e-9) {
      adapter.log.warn("Ungültiger Wert für " + id + ": " + value + " (erlaubt: " + lim.min + " bis " + lim.max + " in Schritten von " + lim.step + ") - Befehl wird nicht gesendet");
      return null;
    }
  }
  return Math.round(n * 10);
}

// Only the newest command per data point is written: a command that is still waiting for the connection
// is dropped as soon as a newer command for the same data point has arrived
const latestCommand = {};
let commandCounter = 0;
function newCommand(id, value) {
  const tok = {id: id, n: ++commandCounter, value: value, logged: false};
  latestCommand[id] = tok;
  return tok;
}
function superseded(tok) {
  if (!tok || latestCommand[tok.id] === tok) return false;
  if (!tok.logged) {
    tok.logged = true;
    const newer = latestCommand[tok.id];
    adapter.log.info("Steuerbefehl " + tok.id + (tok.value === undefined ? "" : " = " + tok.value) + " verworfen, " +
      (newer.value === undefined ? "ein neuerer Befehl folgt" : "neuerer Wert " + newer.value + " folgt"));
  }
  return true;
}

// Control commands that are not plain numbers: check everything before anything is sent
function toMode(value, id) {
  const n = Number(value);
  if (value === null || value === "" || typeof value === "boolean" || !Number.isInteger(n) || n < 0 || n > 4) {
    adapter.log.warn("Ungültiger Wert für " + id + ": " + value + " (erlaubt: ganze Zahlen 0 bis 4) - Befehl wird nicht gesendet");
    return null;
  }
  return n;
}
// "hh:mm" or "hh:mm:ss" -> [hour, minute, second]; 24:00 only if allow24
function parseClock(value, withSeconds, allow24) {
  if (typeof value !== "string") return null;
  const m = /^(\d{1,2}):(\d{2})(?::(\d{2}))?$/.exec(value.trim());
  if (!m) return null;
  if (m[3] !== undefined && !withSeconds) return null;
  const h = Number(m[1]), min = Number(m[2]), sec = m[3] === undefined ? 0 : Number(m[3]);
  if (min > 59 || sec > 59) return null;
  if (h > 23 && !(allow24 && h === 24 && min === 0 && sec === 0)) return null;
  return [h, min, sec];
}
// "dd.mm.yy" or "dd.mm.yyyy" -> [day, month, year (two digits)]
function parseDate(value) {
  if (typeof value !== "string") return null;
  const m = /^(\d{1,2})\.(\d{1,2})\.(\d{2}|\d{4})$/.exec(value.trim());
  if (!m) return null;
  const d = Number(m[1]), mo = Number(m[2]);
  if (d < 1 || d > 31 || mo < 1 || mo > 12) return null;
  return [d, mo, Number(m[3].slice(-2))];
}
// reads the states one after the other; a missing state is reported and the command is not sent
function readStates(ids, cb) {
  const values = {};
  (function next(i) {
    if (i >= ids.length) return cb(values);
    adapter.getState(ids[i], function(err, state) {
      if (err || !state) {
        adapter.log.warn("Befehl wird nicht gesendet: " + ids[i] + " kann nicht gelesen werden");
        return;
      }
      values[ids[i]] = state.val;
      next(i + 1);
    });
  })(0);
}

function controlluxtronik(id, state) {
  try {
    let tenths = null;
    if (NUMERIC_CONTROLS.indexOf(id) >= 0) {
      tenths = toTenths(state, id);
      if (tenths === null) return;
    }
    switch (id) {
      case "control.BWs":
        adapter.log.debug("Setze Warmwasser-Soll auf: " + state);
        bwretry = 0;
        lastsetbws = tenths;
        controlbws(tenths, newCommand(id, state));
        break;

      case "control.ModusWW": {
        const mode = toMode(state, id);
        if (mode === null) return;
        adapter.log.debug("Setze Modus Warmwasser auf: " + modus[mode]);
        controlmodusww(mode, newCommand(id, state));
        break;
      }

      case "control.ModusHeizung": {
        const mode = toMode(state, id);
        if (mode === null) return;
        adapter.log.debug("Setze Modus Heizung auf: " + modus[mode]);
        controlmodusheizung(mode, newCommand(id, state));
        break;
      }

      case "control.NachtAbs":
        adapter.log.debug("Setze Nachtabsenkung auf: " + state + "°C");
        controlnachtabs(tenths, newCommand(id, state));
        break;

      case "control.ParaVHK":
        adapter.log.debug("Setze Parallelverschiebung Heizkurve auf: " + state + "°C");
        controlparavhk(tenths, newCommand(id, state));
        break;

      case "control.EndpunktHK":
        adapter.log.debug("Setze Endpunkt Heizkurve auf: " + state + "°C");
        controlendpunkthk(tenths, newCommand(id, state));
        break;

      case "control.AbwRLs":
        adapter.log.debug("Setze Abweichung Rücklauf SOLL auf: " + state + "°C");
        controlabwrls(tenths, newCommand(id, state));
        break;

      case "control.HystBWs":
        adapter.log.debug("Setze Hysterese Brauchwasser auf: " + state + "°C");
        controlhystbw(tenths, newCommand(id, state));
        break;

      case "control.HystHKs":
        adapter.log.debug("Setze Hysterese Heizung auf: " + state + "°C");
        controlhysthk(tenths, newCommand(id, state));
        break;

      case "control.SchaltzWoBW.senden": {
        adapter.log.debug("Sende Schaltzeiten BW Woche");
        const ids = ["Start1", "Ende1", "Start2", "Ende2"].map(function(n) { return "control.SchaltzWoBW." + n; });
        readStates(ids, function(v) {
          const parsed = [];
          for (let i = 0; i < ids.length; i++) {
            const t = parseClock(v[ids[i]], false, true);
            if (!t) {
              adapter.log.warn("Ungültige Schaltzeit " + ids[i] + ": " + v[ids[i]] + " (erwartet hh:mm von 00:00 bis 24:00) - Befehl wird nicht gesendet");
              return;
            }
            parsed.push(t);
          }
          for (let i = 0; i < parsed.length; i++) {
            data3201array[2 + 2 * i] = parsed[i][0];
            data3201array[3 + 2 * i] = parsed[i][1];
          }
          controlSchaltzWoBW(data3201array, newCommand(id));
        });
        break;
      }

      case "control.Zeit.senden": {
        adapter.log.debug("Sende Zeit und Datum");
        const idDatum = "control.Zeit.datum", idDow = "control.Zeit.dow", idUhr = "control.Zeit.uhrzeit";
        readStates([idDatum, idDow, idUhr], function(v) {
          const d = parseDate(v[idDatum]);
          const t = parseClock(v[idUhr], true, false);
          const dow = Number(v[idDow]);
          if (!d) {
            adapter.log.warn("Ungültiges Datum: " + v[idDatum] + " (erwartet dd.mm.yy) - Zeit wird nicht gesendet");
            return;
          }
          if (!t) {
            adapter.log.warn("Ungültige Uhrzeit: " + v[idUhr] + " (erwartet hh:mm:ss oder hh:mm) - Zeit wird nicht gesendet");
            return;
          }
          if (v[idDow] === null || v[idDow] === "" || typeof v[idDow] === "boolean" || !Number.isInteger(dow) || dow < 0 || dow > 6) {
            adapter.log.warn("Ungültiger Wochentag: " + v[idDow] + " (erlaubt: 0 bis 6) - Zeit wird nicht gesendet");
            return;
          }
          data2701array[2] = d[2];
          data2701array[3] = d[1];
          data2701array[4] = d[0];
          data2701array[5] = dow;
          data2701array[6] = t[0];
          data2701array[7] = t[1];
          data2701array[8] = t[2];
          controlZeit(data2701array, newCommand(id));
        });
        break;
      }

      default:
        if (id.includes("control.SchaltzWoBW.Start") || id.includes("control.SchaltzWoBW.Ende")) {
          schaltzbwblock = true;
          later(function() {
            schaltzbwblock = false;
          }, 60000);
        } else if (id.includes("control.Zeit.uhrzeit") || id.includes("control.Zeit.dow") || id.includes("control.Zeit.datum")) {
          zeitblock = true;
          later(function() {
            zeitblock = false;
          }, 60000);
        }
    }
  } catch (e) {
    adapter.log.warn("controlluxtronik-Fehler: " + e)
  }
} //end controlluxtronik

function controlbws(statebws, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlbws(statebws, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  callluxtronik3501(statebws);
} //end controlbws

function controlmodusww(statemodusww, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlmodusww(statemodusww, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  callluxtronik3506(statemodusww);
} //end controlmodusww

function controlmodusheizung(statemodusheizung, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlmodusheizung(statemodusheizung, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  callluxtronik3406(statemodusheizung);
} //end controlmodusheizung

function controlabwrls(stateabwrls, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlabwrls(stateabwrls, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  adapter.log.debug("Heizkurvenfunktion aktiviert");
  lastData3400 = null;
  runTx("Heizkurve", [
    callluxtronik3400,
    function() {
      if (!lastData3400 || lastData3400.length < 11) {
        adapter.log.warn("Heizkurve nicht geändert: die aktuellen Werte konnten nicht von der Luxtronik gelesen werden, bitte später erneut senden");
        return;
      }
      var dataHK = lastData3400.map(function(v) { return String(v).trim(); });
      dataHK[0] = 3401;
      dataHK[2] = stateabwrls;
      callluxtronik3401(dataHK);
    },
    callluxtronik3400
  ]);
} //end controlabwrls

function controlnachtabs(statenachtabs, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlnachtabs(statenachtabs, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  adapter.log.debug("Heizkurvenfunktion aktiviert");
  lastData3400 = null;
  runTx("Heizkurve", [
    callluxtronik3400,
    function() {
      if (!lastData3400 || lastData3400.length < 11) {
        adapter.log.warn("Heizkurve nicht geändert: die aktuellen Werte konnten nicht von der Luxtronik gelesen werden, bitte später erneut senden");
        return;
      }
      var dataHK = lastData3400.map(function(v) { return String(v).trim(); });
      dataHK[0] = 3401;
      dataHK[5] = statenachtabs;
      callluxtronik3401(dataHK);
    },
    callluxtronik3400
  ]);
} //end controlnachtabs

function controlparavhk(stateparavhk, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlparavhk(stateparavhk, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  adapter.log.debug("Heizkurvenfunktion aktiviert");
  lastData3400 = null;
  runTx("Heizkurve", [
    callluxtronik3400,
    function() {
      if (!lastData3400 || lastData3400.length < 11) {
        adapter.log.warn("Heizkurve nicht geändert: die aktuellen Werte konnten nicht von der Luxtronik gelesen werden, bitte später erneut senden");
        return;
      }
      var dataHK = lastData3400.map(function(v) { return String(v).trim(); });
      dataHK[0] = 3401;
      dataHK[4] = stateparavhk;
      callluxtronik3401(dataHK);
    },
    callluxtronik3400
  ]);
} //end controlparavhk

function controlendpunkthk(stateendpunkthk, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlendpunkthk(stateendpunkthk, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  adapter.log.debug("Heizkurvenfunktion aktiviert");
  lastData3400 = null;
  runTx("Heizkurve", [
    callluxtronik3400,
    function() {
      if (!lastData3400 || lastData3400.length < 11) {
        adapter.log.warn("Heizkurve nicht geändert: die aktuellen Werte konnten nicht von der Luxtronik gelesen werden, bitte später erneut senden");
        return;
      }
      var dataHK = lastData3400.map(function(v) { return String(v).trim(); });
      dataHK[0] = 3401;
      dataHK[3] = stateendpunkthk;
      callluxtronik3401(dataHK);
    },
    callluxtronik3400
  ]);
} //end controlendpunkthk



function controlhystbw(statehystbw, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlhystbw(statehystbw, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  adapter.log.debug("Hysteresefunktion aktiviert");
  lastData2100 = null;
  runTx("Hysterese", [
    callluxtronik2100,
    function() {
      if (!lastData2100 || lastData2100.length < 10) {
        adapter.log.warn("Hysterese nicht geändert: die aktuellen Werte konnten nicht von der Luxtronik gelesen werden, bitte später erneut senden");
        return;
      }
      var dataHyst = lastData2100.map(function(v) { return String(v).trim(); });
      dataHyst[0] = 2101;
      dataHyst[9] = statehystbw;
      callluxtronik2101(dataHyst);
    },
    callluxtronik2100
  ]);
} //end controlhystbw

function controlhysthk(statehysthk, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlhysthk(statehysthk, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  adapter.log.debug("Hysteresefunktion aktiviert");
  lastData2100 = null;
  runTx("Hysterese", [
    callluxtronik2100,
    function() {
      if (!lastData2100 || lastData2100.length < 10) {
        adapter.log.warn("Hysterese nicht geändert: die aktuellen Werte konnten nicht von der Luxtronik gelesen werden, bitte später erneut senden");
        return;
      }
      var dataHyst = lastData2100.map(function(v) { return String(v).trim(); });
      dataHyst[0] = 2101;
      dataHyst[3] = statehysthk;
      callluxtronik2101(dataHyst);
    },
    callluxtronik2100
  ]);
} //end controlhysthk

function controlSchaltzWoBW(data3201array, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlSchaltzWoBW(data3201array, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  schaltzbwblock = false;
  callluxtronik3201(data3201array);
} //end controlSchaltzWoBW

function controlZeit(data2701array, tok) {
  if (superseded(tok)) return;
  if (isBusy()) {
    adapter.log.debug("warte auf " + warteauf);
    checkStaleLock();
    later(function() {
      controlZeit(data2701array, tok);
    }, 1000);
    return;
  }
  clientconnectionerror = 0;
  schaltzbwblock = false;
  callluxtronik2701(data2701array);
} //end controlZeit

function callluxtronik1100() {
  clientconnection = true;
  warteauf = "callluxtronik1100";
  var datacount1100 = 0;
  var client = createSocket();
  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    client.write('1100\r\n'); // send data to through the client to the host
  });

  client.on('error', function(ex) {
    adapter.log.warn("1100 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    datacount1100++;
    if (datastring.includes("1100") === true && (datastring.split(';')).length === (parseInt((datastring.split(';'))[1]) + 2)) {
      datacount1100 = 0;
      adapter.log.debug("Data1100 complete, destroy connection")
      client.destroy();
    } else if (datacount1100 > 5) {
      datacount1100 = 0;
      adapter.log.debug("Data1100 NOT complete, destroy connection")
      client.destroy();
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {
      if (datastring.length > 40) {
        var data1100array = datastring.split(';');

        adapter.log.debug("Anzahl Elemente data1100array: " + data1100array.length);
        adapter.log.debug("Anzahl Elemente data1100array SOLL: " + (parseInt(data1100array[1]) + 2))

        if (data1100array.length === parseInt(data1100array[1]) + 2) {
          adapter.log.debug("Datensatz 1100: " + data1100array);

          if (data1100array[8] != lastsetbws) {
            adapter.log.info("BW-Solltemperatur nicht korrekt gesetzt, Vorgang wird wiederholt");
            data1100error++;
            if (data1100error < 6) {
              controlbws(lastsetbws);
            } else {
              adapter.log.warn("Achtung, Setzen korrekter BW-Solltemperatur mehrmals fehlgeschlagen");
              commWarn("Verbindung wird zurückgesetzt");
              restartAdapter();
            }
          } else {
            data1100error = 0;
            adapter.setState("temperaturen.AUT", data1100array[6] / 10, true);
            adapter.setState("temperaturen.RL", data1100array[3] / 10, true);
            adapter.setState("temperaturen.VL", data1100array[2] / 10, true);
            adapter.setState("temperaturen.RLs", data1100array[4] / 10, true);
            adapter.setState("temperaturen.HG", data1100array[5] / 10, true);
            adapter.setState("temperaturen.BWi", data1100array[7] / 10, true);
            adapter.setState("temperaturen.BWs", data1100array[8] / 10, true);
            adapter.setState("temperaturen.WQe", data1100array[9] / 10, true);
            adapter.setState("temperaturen.WQa", data1100array[10] / 10, true);
            adapter.setState("temperaturen.MK1VLi", data1100array[11] / 10, true);
            adapter.setState("temperaturen.MK1VLs", data1100array[12] / 10, true);
            adapter.setState("temperaturen.RS", data1100array[13] / 10, true);
          }
        } else {
          adapter.log.debug("Datenarray1100 unvollständig, keine Werte gesetzt");
          data1100error++;
        }
      } else {
        adapter.log.debug("Datensatz1100 unvollständig, keine Werte gesetzt");
        data1100error++;
      }
      if (data1100error > 4) {
        commWarn("Achtung, mehrfach unvollständiger Datensatz 1100");
        commWarn("Verbindung wird zurückgesetzt");
        restartAdapter();
      }
    } catch (e) {
      adapter.log.warn("callluxtronik1100 - Fehler: " + e);
    }
    adapter.log.debug("Daten 1100 fertig verarbeitet.")
    clientconnection = false;
  });
} //callluxtronik1100

function callluxtronik1800() {
  clientconnection = true;
  warteauf = "callluxtronik1800";
  var client = createSocket();
  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    client.write('1800\r\n'); // send data to through the client to the host
  });

  client.on('error', function(ex) {
    adapter.log.warn("1800 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    if (answer1800Complete(datastring)) {
      client.destroy();
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {
      if (datastring.length > 500) {
        data1800array = alignLines1800(datastring.split('\r\n'));
        adapter.log.debug("Datensatz 1800: " + data1800array);
        adapter.log.debug("Anzahl Elemente data1800array: " + data1800array.length);
        const problem1800 = data1800array.length > 21 ? check1800(data1800array) : 'nur ' + data1800array.length + ' Zeilen';
        if (problem1800 === null) {

          temperaturen = data1800array[2].split(';'); //1100
          adapter.setState("temperaturen.AUT", temperaturen[6] / 10, true);
          adapter.setState("temperaturen.RL", temperaturen[3] / 10, true);
          adapter.setState("temperaturen.VL", temperaturen[2] / 10, true);
          adapter.setState("temperaturen.RLs", temperaturen[4] / 10, true);
          adapter.setState("temperaturen.HG", temperaturen[5] / 10, true);
          adapter.setState("temperaturen.BWi", temperaturen[7] / 10, true);
          adapter.setState("temperaturen.BWs", temperaturen[8] / 10, true);
          if (pollfunction == true && temperaturen[8] / 10 >= CONTROL_LIMITS["control.BWs"].min && temperaturen[8] / 10 <= CONTROL_LIMITS["control.BWs"].max) {
            adapter.setState("control.BWs", temperaturen[8] / 10, true);
          }
          adapter.setState("temperaturen.WQe", temperaturen[9] / 10, true);
          adapter.setState("temperaturen.WQa", temperaturen[10] / 10, true);
          adapter.setState("temperaturen.MK1VLi", temperaturen[11] / 10, true);
          adapter.setState("temperaturen.MK1VLs", temperaturen[12] / 10, true);
          adapter.setState("temperaturen.RS", temperaturen[13] / 10, true);

          eingaenge = data1800array[3].split(';'); //1200
          adapter.setState("eingaenge.ASD", !!+eingaenge[2], true);
          adapter.setState("eingaenge.EVU", !!+eingaenge[3], true);
          adapter.setState("eingaenge.HD", !!+eingaenge[4], true);
          adapter.setState("eingaenge.MOT", !!+eingaenge[5], true);
          adapter.setState("eingaenge.ND", !!+eingaenge[6], true);
          adapter.setState("eingaenge.PEX", !!+eingaenge[7], true);

          ausgaenge = data1800array[4].split(';'); //1300

          var solpu = "Ventilator_Brunnen_oder_Soleumwaelzpumpe";
          adapter.setState("ausgaenge.Abtauventil", !!+ausgaenge[2], true);
          adapter.setState("ausgaenge.Brauchwarmwasserumwaelzpumpe", !!+ausgaenge[3], true);
          adapter.setState("ausgaenge.Fussbodenheizungsumwaelzpumpe", !!+ausgaenge[4], true);
          adapter.setState("ausgaenge.Heizungsumwaelzpumpe", !!+ausgaenge[5], true);
          adapter.setState("ausgaenge.Mischer_1_Auf", !!+ausgaenge[6], true);
          adapter.setState("ausgaenge.Mischer_1_Zu", !!+ausgaenge[7], true);
          adapter.setState("ausgaenge.Ventilation_des_Waermepumpengehaeuses", !!+ausgaenge[8], true);
          adapter.setState("ausgaenge." + solpu, !!+ausgaenge[9], true);
          adapter.setState("ausgaenge.Verdichter_1_in_Waermepumpe", !!+ausgaenge[10], true);
          adapter.setState("ausgaenge.Verdichter_2_in_Waermepumpe", !!+ausgaenge[11], true);
          adapter.setState("ausgaenge.Zusatzumwaelzpumpe_Zirkulationspumpe", !!+ausgaenge[12], true);
          adapter.setState("ausgaenge.Zweiter_Waermeerzeuger_1", !!+ausgaenge[13], true);
          adapter.setState("ausgaenge.Zweiter_Waermeerzeuger_2_Sammelstoerung", !!+ausgaenge[14], true);

          ablaufzeiten = data1800array[5].split(';'); //1400

          adapter.getState('ablaufzeiten.WPseit', function(err, state) {
            if (state) {
              adapter.log.debug("Laufzeit:" + (parseInt(ablaufzeiten[2]) * 3600 + parseInt(ablaufzeiten[3]) * 60 + parseInt(ablaufzeiten[4])) + " Vorwert: " + state.val);
              if ((parseInt(ablaufzeiten[2]) * 3600 + parseInt(ablaufzeiten[3]) * 60 + parseInt(ablaufzeiten[4])) == 0 && state.val > 0) {
                adapter.setState('ablaufzeiten.WPseitlast', state.val, true);
                adapter.setState("ablaufzeiten.WPseit", (parseInt(ablaufzeiten[2]) * 3600 + parseInt(ablaufzeiten[3]) * 60 + parseInt(ablaufzeiten[4])), true);
                adapter.log.debug("neue letzte Laufzeit gesetzt");
              } else if ((parseInt(ablaufzeiten[2]) * 3600 + parseInt(ablaufzeiten[3]) * 60 + parseInt(ablaufzeiten[4])) > state.val) {
                adapter.log.debug("WP läuft, WPseitlast wird ersetzt, wenn WP wieder steht");
                adapter.setState("ablaufzeiten.WPseit", (parseInt(ablaufzeiten[2]) * 3600 + parseInt(ablaufzeiten[3]) * 60 + parseInt(ablaufzeiten[4])), true);
              } else {
                adapter.log.debug("keine Änderung");
                adapter.setState("ablaufzeiten.WPseit", (parseInt(ablaufzeiten[2]) * 3600 + parseInt(ablaufzeiten[3]) * 60 + parseInt(ablaufzeiten[4])), true);
              }
            } else {
              adapter.log.debug("kein State");
              adapter.setState("ablaufzeiten.WPseit", (parseInt(ablaufzeiten[2]) * 3600 + parseInt(ablaufzeiten[3]) * 60 + parseInt(ablaufzeiten[4])), true);
            }
          });

          adapter.setState("ablaufzeiten.ZWE1seit", (parseInt(ablaufzeiten[5]) * 3600 + parseInt(ablaufzeiten[6]) * 60 + parseInt(ablaufzeiten[7])), true);
          adapter.setState("ablaufzeiten.ZWE2seit", (parseInt(ablaufzeiten[8]) * 3600 + parseInt(ablaufzeiten[9]) * 60 + parseInt(ablaufzeiten[10])), true);
          adapter.setState("ablaufzeiten.Netzeinv", (parseInt(ablaufzeiten[11])), true);
          adapter.setState("ablaufzeiten.SSPstand", (parseInt(ablaufzeiten[12]) * 60 + parseInt(ablaufzeiten[13])), true);
          adapter.setState("ablaufzeiten.SSPverz", (parseInt(ablaufzeiten[14]) * 60 + parseInt(ablaufzeiten[15])), true);
          adapter.setState("ablaufzeiten.VDstand", (parseInt(ablaufzeiten[16]) * 3600 + parseInt(ablaufzeiten[17]) * 60 + parseInt(ablaufzeiten[18])), true);
          adapter.setState("ablaufzeiten.HRM", (parseInt(ablaufzeiten[19]) * 3600 + parseInt(ablaufzeiten[20]) * 60 + parseInt(ablaufzeiten[21])), true);
          adapter.setState("ablaufzeiten.HRW", (parseInt(ablaufzeiten[22]) * 3600 + parseInt(ablaufzeiten[23]) * 60 + parseInt(ablaufzeiten[24])), true);
          adapter.setState("ablaufzeiten.TDIseit", (parseInt(ablaufzeiten[25]) * 3600 + parseInt(ablaufzeiten[26]) * 60 + parseInt(ablaufzeiten[27])), true);
          adapter.setState("ablaufzeiten.BWsperre", (parseInt(ablaufzeiten[28]) * 3600 + parseInt(ablaufzeiten[29]) * 60 + parseInt(ablaufzeiten[30])), true);

          betriebsstunden = data1800array[6].split(';');
          adapter.setState("betriebsstunden.VD1", toTimeString(betriebsstunden[2]), true);
          adapter.setState("betriebsstunden.Imp1", betriebsstunden[3], true);
          adapter.setState("betriebsstunden.AvVD1", toTimeString(betriebsstunden[4]), true);
          adapter.setState("betriebsstunden.VD2", toTimeString(betriebsstunden[5]), true);
          adapter.setState("betriebsstunden.Imp2", betriebsstunden[6], true);
          adapter.setState("betriebsstunden.AvVD2", toTimeString(betriebsstunden[7]), true);
          adapter.setState("betriebsstunden.ZWE1", toTimeString(betriebsstunden[8]), true);
          adapter.setState("betriebsstunden.ZWE2", toTimeString(betriebsstunden[9]), true);
          adapter.setState("betriebsstunden.WP", toTimeString(betriebsstunden[10]), true);
          adapter.log.debug("BWP" + toTimeString(betriebsstunden[10]) + "hhhh");




          for (var i = 1; i < 6; i++) {
            adapter.setState("fehler." + (6 - i), setfehlertext(data1800array[7 + i]), true);
          }
          for (var i = 1; i < 6; i++) {
            adapter.setState("abschaltungen." + (6 - i), setabschalttext(data1800array[14 + i]), true);
          }

          adapter.setState("status.WPtyp", String((data1800array[21].split(';'))[2]), true);
          adapter.setState("status.SW", String((data1800array[21].split(';'))[3]), true);
          adapter.setState("status.BivStufe", String((data1800array[21].split(';'))[4]), true);
          adapter.setState("status.ANL", setstatustext(String(data1800array[21])), true);




          data1800error = 0;
          if (outageSince) {
            adapter.log.info('Verbindung zur Luxtronik wiederhergestellt (Ausfall: ' + Math.max(1, Math.round((Date.now() - outageSince) / 60000)) + ' Minuten)');
            outageSince = 0;
          }
          commFailures = 0;
          setConnected(true);
        } else {
          commWarn("Antwort 1800 unvollständig (" + problem1800 + "), keine Werte gesetzt");
          data1800error++;
        }
      } else {
        adapter.log.debug("Datensatz1800 unvollständig, keine Werte gesetzt");
        data1800error++;
      }
      if (data1800error > 4) {
        commWarn("Achtung, mehrfach unvollständiger Datensatz 1800");
        commWarn("Verbindung wird zurückgesetzt");
        restartAdapter();
      }
    } catch (e) {
      adapter.log.warn("callluxtronik1800 - Fehler: " + e);
    }
    adapter.log.debug("Daten 1800 fertig verarbeitet.")
    if (pollfunction == false) {
      clientconnection = false;
    }
  });
} //callluxtronik1800


function callluxtronik2100() {
  clientconnection = true;
  warteauf = "callluxtronik2100";
  var datacount2100 = 0;
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    client.write('2100\r\n'); // send data to through the client to the host
  });

  client.on('error', function(ex) {
    adapter.log.warn("2100 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    adapter.log.debug("Datastring: " + datastring);
    datacount2100++;
    if (datastring.includes("2100") === true && (datastring.split(';')).length === (parseInt((datastring.split(';'))[1]) + 2)) {
      datacount2100 = 0;
      adapter.log.debug("Data complete, destroy connection")
      client.destroy();
    } else if (datacount2100 > 5) {
      datacount2100 = 0;
      adapter.log.debug("Data2100 NOT complete, destroy connection")
      client.destroy();
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {
      if (datastring.length > 10) {
        var data2100array = datastring.split(';');
        adapter.log.debug("Anzahl Elemente data2100array: " + data2100array.length);
        adapter.log.debug("Anzahl Elemente data2100array SOLL: " + (parseInt(data2100array[1]) + 2))
        if (data2100array.length === parseInt(data2100array[1]) + 2) {
          lastData2100 = data2100array.slice();
          adapter.log.debug("Anzahl Elemente data2100array: " + data2100array.length);
          adapter.log.debug("Datensatz 2100: " + data2100array);

          adapter.setStateChanged("temperaturen.einstellungen.RLBegr", data2100array[2] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.HystHR", data2100array[3] / 10, true);
          if (pollfunction == true) {
            adapter.setState("control.HystHKs", data2100array[3] / 10, true);
          }
          adapter.setStateChanged("temperaturen.einstellungen.TRErhMax", data2100array[4] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.Freig2VD", data2100array[5] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.FreigZWE", data2100array[6] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.T-Luftabt", data2100array[7] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.TDIsoll", data2100array[8] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.HystBW", data2100array[9] / 10, true);
          if (pollfunction == true) {
            adapter.setState("control.HystBWs", data2100array[9] / 10, true);
          }
          adapter.setStateChanged("temperaturen.einstellungen.VL2VDBW", data2100array[10] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.TAussenMax", data2100array[11] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.TAussenMin", data2100array[12] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.TWQMin", data2100array[13] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.THGMax", data2100array[14] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.TLAbtEnde", data2100array[15] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.AbsenkBis", data2100array[16] / 10, true);
          adapter.setStateChanged("temperaturen.einstellungen.VLmax", data2100array[17] / 10, true);
          data2100error = 0;
          settingsRead("2100");
        } else {
          adapter.log.debug("Datenarray2100 unvollständig, keine Werte gesetzt")
          data2100error++;
        }
      } else {
        adapter.log.debug("Datensatz2100 unvollständig, keine Werte gesetzt")
        data2100error++;
      }
      if (data2100error > 4) {
        // settings are read again with the next cycle; resetting the connection does not help here
        data2100error = 0;
      }
    } catch (e) {
      adapter.log.warn("callluxtronik2100 - Fehler: " + e);
    }
    adapter.log.debug("Daten 2100 fertig verarbeitet.")

    if (pollfunction == false) {
      clientconnection = false;
    }
  });

} //end callluxtronik2100

function callluxtronik3405() {
  clientconnection = true;
  warteauf = "callluxtronik3405";
  var datacount3405 = 0;
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    client.write('3405\r\n'); // send data to through the client to the host
  });

  client.on('error', function(ex) {
    adapter.log.warn("3405 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    datacount3405++;
    if (datastring.includes("3405") === true && (datastring.split(';')).length === (parseInt((datastring.split(';'))[1]) + 2)) {
      datacount3405 = 0;
      adapter.log.debug("Data complete, destroy connection")
      client.destroy();
    } else if (datacount3405 > 5) {
      datacount3405 = 0;
      adapter.log.debug("Data3405 NOT complete, destroy connection")
      client.destroy();
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {
      if (datastring.length > 7) {
        var data3405array = datastring.split(';');
        adapter.log.debug("Anzahl Elemente data3405array: " + data3405array.length);
        adapter.log.debug("Anzahl Elemente data3405array SOLL: " + (parseInt(data3405array[1]) + 2))
        if (data3405array.length === parseInt(data3405array[1]) + 2) {
          adapter.log.debug("Datensatz 3405: " + data3405array[2]);
          adapter.log.debug("Modus Heizung: " + modus[parseInt(data3405array[2])]);


          adapter.setState("status.ModusHeizung", parseInt(data3405array[2]), true);
          if (pollfunction == true) {
            adapter.setState("control.ModusHeizung", parseInt(data3405array[2]), true);
          }
          data3405error = 0;
          settingsRead("3405");
        } else {
          adapter.log.debug("Datenarray3405 unvollständig, keine Werte gesetzt")
          data3405error++;
        }
      } else {
        adapter.log.debug("Datensatz3405 unvollständig, keine Werte gesetzt")
        data3405error++;
      }
      if (data3405error > 4) {
        // settings are read again with the next cycle; resetting the connection does not help here
        data3405error = 0;
      }
    } catch (e) {
      adapter.log.warn("callluxtronik3405 - Fehler: " + e);
    }
    adapter.log.debug("Daten 3405 fertig verarbeitet.")

    if (pollfunction == false) {
      clientconnection = false;
    }
  });
} //endcallluxtronik3405

function callluxtronik3505() {
  clientconnection = true;
  warteauf = "callluxtronik3505";
  var datacount3505 = 0;
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    client.write('3505\r\n'); // send data to through the client to the host
  });

  client.on('error', function(ex) {
    adapter.log.warn("3505 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    datacount3505++;
    if (datastring.includes("3505;1") === true && (datastring.split(';')).length === (parseInt((datastring.split(';'))[1]) + 2)) {
      datacount3505 = 0;
      adapter.log.debug("Data complete, destroy connection")
      client.destroy();
    } else if (datacount3505 > 5) {
      datacount3505 = 0;
      adapter.log.debug("Data3505 NOT complete, destroy connection")
      client.destroy();
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {
      if (datastring.length > 7) {
        var data3505array = datastring.split(';');
        adapter.log.debug("Anzahl Elemente data3505array: " + data3505array.length);
        adapter.log.debug("Anzahl Elemente data3505array SOLL: " + (parseInt(data3505array[1]) + 2));
        if (data3505array.length === parseInt(data3505array[1]) + 2) {
          adapter.log.debug("Datensatz 3505: " + data3505array[2]);
          adapter.log.debug("Modus Warmwasser: " + modus[parseInt(data3505array[2])]);

          adapter.setState("status.ModusWW", parseInt(data3505array[2]), true);
          if (pollfunction == true) {
            adapter.setState("control.ModusWW", parseInt(data3505array[2]), true);
          }
          data3505error = 0;
          settingsRead("3505");
        } else {
          adapter.log.debug("Datenarray3505 unvollständig, keine Werte gesetzt");
          data3505error++;
        }
      } else {
        adapter.log.debug("Datensatz3505 unvollständig, keine Werte gesetzt");
        data3505error++;
      }
      if (data3505error > 4) {
        // settings are read again with the next cycle; resetting the connection does not help here
        data3505error = 0;
      }
    } catch (e) {
      adapter.log.warn("callluxtronik3505 - Fehler: " + e);
    }
    adapter.log.debug("Daten 3505 fertig verarbeitet.")
    if (pollfunction == false) {
      clientconnection = false;
    }
  });
} //endcallluxtronik3505

function callluxtronik3200() {
  clientconnection = true;
  warteauf = "callluxtronik3200";
  var datacount3200 = 0;
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    client.write('3200\r\n'); // send data to through the client to the host
  });

  client.on('error', function(ex) {
    adapter.log.warn("3200 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    datacount3200++;
    if (datastring.includes("3200;8") === true && (datastring.split(';')).length === (parseInt((datastring.split(';'))[1]) + 2)) {
      datacount3200 = 0;
      adapter.log.debug("Data complete, destroy connection")
      client.destroy();
    } else if (datacount3200 > 5) {
      datacount3200 = 0;
      adapter.log.debug("Data3200 NOT complete, destroy connection")
      client.destroy();
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {
      if (datastring.length > 15) {
        var data3200array = (datastring.replace(/(\r\n|\n|\r)/gm, "")).split(';');
        adapter.log.debug("Anzahl Elemente datacount3200array: " + data3200array.length);
        adapter.log.debug("Anzahl Elemente data3200array SOLL: " + (parseInt(data3200array[1]) + 2));
        if ((datastring.split(';')).length === (parseInt((datastring.split(';'))[1]) + 2)) {
          adapter.log.debug("Datensatz 3200: " + data3200array);
          adapter.log.debug("Schaltzeiten BW Woche: ");
          adapter.log.debug("Start1: " + data3200array[2].padStart(2, '0') + ":" + data3200array[3].padStart(2, '0'));
          adapter.log.debug("Ende1: " + data3200array[4].padStart(2, '0') + ":" + data3200array[5].padStart(2, '0'));
          adapter.log.debug("Start2: " + data3200array[6].padStart(2, '0') + ":" + data3200array[7].padStart(2, '0'));
          adapter.log.debug("Ende2: " + data3200array[8].padStart(2, '0') + ":" + data3200array[9].padStart(2, '0'));
          if (schaltzbwblock == false) {
            adapter.setState("control.SchaltzWoBW.Start1", data3200array[2].padStart(2, '0') + ":" + data3200array[3].padStart(2, '0'), true);
            adapter.setState("control.SchaltzWoBW.Ende1", data3200array[4].padStart(2, '0') + ":" + data3200array[5].padStart(2, '0'), true);
            adapter.setState("control.SchaltzWoBW.Start2", data3200array[6].padStart(2, '0') + ":" + data3200array[7].padStart(2, '0'), true);
            adapter.setState("control.SchaltzWoBW.Ende2", data3200array[8].padStart(2, '0') + ":" + data3200array[9].padStart(2, '0'), true);
          }
          adapter.setState("status.SchaltzWoBW.Start1", data3200array[2].padStart(2, '0') + ":" + data3200array[3].padStart(2, '0'), true);
          adapter.setState("status.SchaltzWoBW.Ende1", data3200array[4].padStart(2, '0') + ":" + data3200array[5].padStart(2, '0'), true);
          adapter.setState("status.SchaltzWoBW.Start2", data3200array[6].padStart(2, '0') + ":" + data3200array[7].padStart(2, '0'), true);
          adapter.setState("status.SchaltzWoBW.Ende2", data3200array[8].padStart(2, '0') + ":" + data3200array[9].padStart(2, '0'), true);

          data3200error = 0;
          settingsRead("3200");
        } else {
          adapter.log.debug("Datenarray3200 unvollständig, keine Werte gesetzt");
          data3200error++;
        }
      } else {
        adapter.log.debug("Datensatz3200 unvollständig, keine Werte gesetzt");
        data3200error++;
      }
      if (data3200error > 4) {
        // settings are read again with the next cycle; resetting the connection does not help here
        data3200error = 0;
      }
    } catch (e) {
      adapter.log.warn("callluxtronik3200 - Fehler: " + e);
    }
    adapter.log.debug("Daten 3200 fertig verarbeitet.")

    if (pollfunction == true) {
      pollfunction = false;
      clientconnection = false;
    } else {
      clientconnection = false;
    }


  });
} //endcallluxtronik3200

function callluxtronik3400() {
  clientconnection = true;
  warteauf = "callluxtronik3400";
  var datacount3400 = 0;
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    client.write('3400\r\n'); // send data to through the client to the host
  });

  client.on('error', function(ex) {
    adapter.log.warn("3400 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    datacount3400++;
    if (datastring.includes("3400;9") === true && (datastring.split(';')).length === (parseInt((datastring.split(';'))[1]) + 2)) {
      datacount3400 = 0;
      adapter.log.debug("Data complete, destroy connection")
      client.destroy();
    } else if (datacount3400 > 5) {
      datacount3400 = 0;
      adapter.log.debug("Data3400 NOT complete, destroy connection")
      client.destroy();
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {
      if (datastring.length > 20) {
        var data3400array = datastring.split(';');
        adapter.log.debug("Anzahl Elemente data3400array: " + data3400array.length);
        adapter.log.debug("Anzahl Elemente data3400array SOLL: " + (parseInt(data3400array[1]) + 2));
        if (data3400array.length == 11) {
          lastData3400 = data3400array.slice();
          adapter.log.debug("Datensatz 3400: " + data3400array);
          adapter.log.debug("Abweichung Rücklauf Soll: " + data3400array[2]);
          adapter.log.debug("Endpunkt: " + data3400array[3]);
          adapter.log.debug("Parallelverschiebung: " + data3400array[4]);
          adapter.log.debug("Nachtabsenkung: " + data3400array[5]);

          adapter.setStateChanged("heizkurve.AbwRLs", data3400array[2] / 10, true);
          adapter.setStateChanged("heizkurve.Endpunkt", data3400array[3] / 10, true);
          adapter.setStateChanged("heizkurve.ParaV", data3400array[4] / 10, true);
          adapter.setStateChanged("heizkurve.NachtAbs", data3400array[5] / 10, true);
          if (pollfunction == true) {
            adapter.setState("control.AbwRLs", data3400array[2] / 10, true);
            adapter.setState("control.EndpunktHK", data3400array[3] / 10, true);
            adapter.setState("control.ParaVHK", data3400array[4] / 10, true);
            adapter.setState("control.NachtAbs", data3400array[5] / 10, true);
          }
          data3400error = 0;
          settingsRead("3400");
        } else {
          adapter.log.debug("Datenarray3400 unvollständig, keine Werte gesetzt");
          data3400error++;
        }
      } else {
        adapter.log.debug("Datensatz3400 unvollständig, keine Werte gesetzt");
        data3400error++;
      }
      if (data3400error > 4) {
        // settings are read again with the next cycle; resetting the connection does not help here
        data3400error = 0;
      }
    } catch (e) {
      adapter.log.warn("callluxtronik3400 - Fehler: " + e);
    }
    adapter.log.debug("Daten 3400 fertig verarbeitet.")
    if (hkfunction == true) {
      hkfunction = false;
      adapter.log.debug("Heizkurvenfunktion beendet");

    } else {
      clientconnection = false;
    }
    if (pollfunction == true) {
      pollfunction = false;
      clientconnection = false;
    }
  });
} //endcallluxtronik3400

function callluxtronik3401(hkdata) {
  clientconnection = true;
  warteauf = "callluxtronik3401";
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    errorcount = 0;
    client.write('3401\r\n'); // send data to through the client to the host
    later(function() {
      client.write(hkdata.toString().replace(/,/g, ';') + '\r\n');
    }, 2000);
    later(function() {
      client.write('999\r\n');
    }, 4000);
  });

  client.on('error', function(ex) {
    adapter.log.warn("3401 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    try {
      if (datastring.includes("779") === true && errorcount == 0) {
        errorcount = 1;
        adapter.log.warn("Befehlsverarbeitung unvollständig, bitte nochmal starten");
        adapter.log.warn("Kommunikationsstörung wird behoben gestartet");

        client.write('3401\r\n'); // send data to through the client to the host
        later(function() {
          client.write('3401;0\r\n');
        }, 100);
        later(function() {
          client.write('999\r\n');

        }, 200);

      }

      if (datastring.includes("993\r\n999") === true) {
        client.destroy();
      }
    } catch (e) {
      adapter.log.debug("Fehler Störungsbehebung " + e);
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {

      if (datastring != "") {
        var data3401array = datastring.split('\r\n');
        adapter.log.debug("Heizkurvenwerte neu: " + data3401array);
        if (errorcount == 1) {
          errorcount = 0;
        }
      }
    } catch (e) {
      adapter.log.warn("callluxtronik3401 - Fehler: " + e);
    }
    adapter.log.debug("Daten 3401 fertig verarbeitet.");
    clientconnection = false;
  });
} //end callluxtronik3401


function callluxtronik2101(dataHyst) {
  clientconnection = true;
  warteauf = "callluxtronik2101";
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    errorcount = 0;
    client.write('2101\r\n'); // send data to through the client to the host
    later(function() {
      client.write(dataHyst.toString().replace(/,/g, ';') + '\r\n');
    }, 2000);
    later(function() {
      client.write('999\r\n');
    }, 4000);
  });

  client.on('error', function(ex) {
    adapter.log.warn("2101 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    try {
      if (datastring.includes("779") === true && errorcount == 0) {
        errorcount = 1;
        adapter.log.warn("Befehlsverarbeitung unvollständig, bitte nochmal starten");
        adapter.log.warn("Kommunikationsstörung wird behoben gestartet");

        client.write('2101\r\n'); // send data to through the client to the host
        later(function() {
          client.write('2101;0\r\n');
        }, 100);
        later(function() {
          client.write('999\r\n');

        }, 200);

      }

      if (datastring.includes("993\r\n999") === true) {
        client.destroy();
      }
    } catch (e) {
      adapter.log.debug("Fehler Störungsbehebung " + e);
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {

      if (datastring != "") {
        var data2101array = datastring.split('\r\n');
        adapter.log.debug("Heizkurvenwerte neu: " + data2101array);
        if (errorcount == 1) {
          errorcount = 0;
        }
      }
    } catch (e) {
      adapter.log.warn("callluxtronik2101 - Fehler: " + e);
    }
    adapter.log.debug("Daten 2101 fertig verarbeitet.");
    clientconnection = false;
  });
} //end callluxtronik2101




function callluxtronik3406(statemodusheizung) {
  clientconnection = true;
  warteauf = "callluxtronik3406";
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    client.write('3406\r\n'); // send data to through the client to the host
    later(function() {
      client.write('3406;1;' + statemodusheizung + '\r\n');
    }, 2000);
    later(function() {
      client.write('999\r\n');
    }, 4000);
  });

  client.on('error', function(ex) {
    adapter.log.warn("3406 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    try {
      if (datastring.includes("779") === true && errorcount == 0) {
        errorcount = 1;
        adapter.log.warn("Befehlsverarbeitung unvollständig, bitte nochmal starten");
        adapter.log.warn("Kommunikationsstörung wird behoben gestartet");

        client.write('3406\r\n'); // send data to through the client to the host
        later(function() {
          client.write('3406;0\r\n');
        }, 100);
        later(function() {
          client.write('999\r\n');

        }, 200);

      }

      if (datastring.includes("993\r\n999") === true) {
        client.destroy();
      }
    } catch (e) {
      adapter.log.debug("Fehler Störungsbehebung " + e);
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {
      if (datastring != "") {


        var data3406array = datastring.split('\r\n');
        adapter.log.debug("Modus Heizung neu: " + data3406array[2].slice(-1));

        adapter.setState("status.ModusHeizung", statemodusheizung, true);
      }
    } catch (e) {
      adapter.log.warn("callluxtronik3406 - Fehler: " + e);
    }
    adapter.log.debug("Daten 3406 fertig verarbeitet.")
    clientconnection = false;
  });
} //endcallluxtronik3406

function callluxtronik3506(statemodusww) {
  clientconnection = true;
  warteauf = "callluxtronik3506";
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    client.write('3506\r\n'); // send data to through the client to the host
    later(function() {
      client.write('3506;1;' + statemodusww + '\r\n');
    }, 2000);
    later(function() {
      client.write('999\r\n');
    }, 4000);
  });

  client.on('error', function(ex) {
    adapter.log.warn("3406 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    try {
      if (datastring.includes("779") === true && errorcount == 0) {
        errorcount = 1;
        adapter.log.warn("Befehlsverarbeitung unvollständig, bitte nochmal starten");
        adapter.log.warn("Kommunikationsstörung wird behoben gestartet");

        client.write('3506\r\n'); // send data to through the client to the host
        later(function() {
          client.write('3506;0\r\n');
        }, 100);
        later(function() {
          client.write('999\r\n');

        }, 200);

      }

      if (datastring.includes("993\r\n999") === true) {
        client.destroy();
      }
    } catch (e) {
      adapter.log.debug("Fehler Störungsbehebung " + e);
    }
  });

  client.on('close', function() {
    try {
      adapter.log.debug("Connection closed");
      adapter.log.debug("Datenset: " + datastring);
      if (datastring != "") {
        var data3506array = datastring.split('\r\n');
        adapter.log.debug("Modus Warmwasser neu: " + data3506array[2].slice(-1));

        adapter.setState("status.ModusWW", statemodusww, true);
      }
    } catch (e) {
      adapter.log.warn("callluxtronik3506 - Fehler: " + e);
    }
    adapter.log.debug("Daten 3506 fertig verarbeitet.")
    clientconnection = false;
  });
} //endcallluxtronik3506

function callluxtronik3501(statebws) {
  clientconnection = true;
  warteauf = "callluxtronik3501";
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    adapter.log.debug("statebws = " + statebws);

    datastring = "";
    client.write('3501\r\n'); // send data to through the client to the host
    later(function() {
      client.write('3501;1;' + statebws + '\r\n');
    }, 2000);
    later(function() {
      client.write('999\r\n');
    }, 4000);
  });

  client.on('error', function(ex) {
    adapter.log.warn("3501 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    try {
      if (datastring.includes("779") === true && errorcount == 0) {
        errorcount = 1;
        adapter.log.warn("Befehlsverarbeitung unvollständig, bitte nochmal starten");
        adapter.log.warn("Kommunikationsstörung wird behoben gestartet");

        client.write('3501\r\n'); // send data to through the client to the host
        later(function() {
          client.write('3501;0\r\n');
        }, 100);
        later(function() {
          client.write('999\r\n');

        }, 200);

      }

      if (datastring.includes("993\r\n999") === true) {
        client.destroy();
      }
    } catch (e) {
      adapter.log.debug("Fehler Störungsbehebung " + e);
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    let confirmed = false;
    let answer = null;
    try {
      const line = datastring.split('\r\n')[3];
      if (line !== undefined && line.split(';')[2] !== undefined) answer = line.split(';')[2];
    } catch (e) {
      adapter.log.debug("callluxtronik3501 - Antwort nicht auswertbar: " + e);
    }
    if (answer !== null && answer == lastsetbws) {
      confirmed = true;
      bwretry = 0;
      adapter.log.debug("Warmwasser soll neu: " + answer / 10);
      adapter.setState("temperaturen.BWs", answer / 10, true);
    }
    adapter.log.debug("Daten 3501 fertig verarbeitet.");
    clientconnection = false;
    if (confirmed) {
      whenFree(callluxtronik1100, 3000);
      return;
    }
    // no, incomplete or different answer: the value is not confirmed, so it is repeated (limited)
    bwretry++;
    const reason = datastring === "" ? "keine Antwort" : (answer === null ? "unvollständige Antwort" : "Luxtronik meldet " + answer / 10 + " °C");
    if (bwretry <= 3) {
      adapter.log.info("Warmwasser-Soll " + lastsetbws / 10 + " °C nicht bestätigt (" + reason + "), neuer Versuch in 10 s (" + bwretry + "/3)");
      later(function() {
        controlbws(lastsetbws);
      }, 10000);
    } else {
      adapter.log.warn("Warmwasser-Soll " + lastsetbws / 10 + " °C konnte nach 3 Wiederholungen nicht gesetzt werden (" + reason + "), Vorgang abgebrochen");
    }
  });
} //endcallluxtronik3501



function callluxtronik3201(data3201array) {
  clientconnection = true;
  warteauf = "callluxtronik3201";
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    errorcount = 0;
    client.write('3201\r\n'); // send data to through the client to the host
    later(function() {
      client.write(data3201array.toString().replace(/,/g, ';') + '\r\n');
    }, 2000);
    later(function() {
      client.write('999\r\n');
    }, 4000);
  });

  client.on('error', function(ex) {
    adapter.log.warn("3201 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    try {
      if (datastring.includes("779") === true && errorcount == 0) {
        errorcount = 1;
        adapter.log.warn("Befehlsverarbeitung unvollständig, bitte nochmal starten");
        adapter.log.warn("Kommunikationsstörung wird behoben gestartet");

        client.write('3201\r\n'); // send data to through the client to the host
        later(function() {
          client.write('3201;0\r\n');
        }, 100);
        later(function() {
          client.write('999\r\n');

        }, 200);

      }

      if (datastring.includes("993\r\n999") === true) {
        client.destroy();
      }
    } catch (e) {
      adapter.log.debug("Fehler Störungsbehebung " + e);
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {

      if (datastring != "") {
        var data3201array = datastring.split('\r\n');
        adapter.log.debug("Schaltzeiten neu: " + data3201array);
        whenFree(callluxtronik3200, 2000)
        if (errorcount == 1) {
          errorcount = 0;
        }
      }
    } catch (e) {
      adapter.log.warn("callluxtronik3201 - Fehler: " + e);
    }
    adapter.log.debug("Daten 3201 fertig verarbeitet.");
    clientconnection = false;
  });
} //end callluxtronik3201


function callluxtronik2701(data2701array) {
  clientconnection = true;
  warteauf = "callluxtronik2701";
  var client = createSocket();

  client.connect(port, deviceIpAdress, function() {
    // write out connection details
    adapter.log.debug('Connected to Luxtronik');
    datastring = "";
    errorcount = 0;
    client.write('2701\r\n'); // send data to through the client to the host
    later(function() {
      client.write(data2701array.toString().replace(/,/g, ';') + '\r\n');
    }, 2000);
    later(function() {
      client.write('999\r\n');
    }, 4000);
  });

  client.on('error', function(ex) {
    adapter.log.warn("2701 connection error: " + ex);
  });

  client.on('data', function(data) {
    datastring += data;
    try {
      if (datastring.includes("779") === true && errorcount == 0) {
        errorcount = 1;
        adapter.log.warn("Befehlsverarbeitung 2701 unvollständig, bitte nochmal starten");
        adapter.log.warn("Kommunikationsstörung wird behoben gestartet");

        client.write('2701\r\n'); // send data to through the client to the host
        later(function() {
          client.write('2701;0\r\n');
        }, 100);
        later(function() {
          client.write('999\r\n');

        }, 200);

      }

      if (datastring.includes("993\r\n999") === true) {
        client.destroy();
      }
    } catch (e) {
      adapter.log.debug("Fehler Störungsbehebung " + e);
    }
  });

  client.on('close', function() {
    adapter.log.debug("Connection closed");
    adapter.log.debug("Datenset: " + datastring);
    adapter.log.debug("Anzahl Elemente Datenset: " + datastring.length);
    try {

      if (datastring != "") {
        var data2701array = datastring.split('\r\n');
        adapter.log.debug("Zeit und Datum neu: " + data2701array);
        //later(callluxtronik3200, 2000)
        if (errorcount == 1) {
          errorcount = 0;
        }
      }
    } catch (e) {
      adapter.log.warn("callluxtronik2701 - Fehler: " + e);
    }
    adapter.log.debug("Daten 2701 fertig verarbeitet.");
    clientconnection = false;
  });
} //end callluxtronik2701

function setfehlertext(fehlerinfo) {
  try {
    var fehlerarray = fehlerinfo.split(';');
    var fehlercode = fehlerarray[3];
    var fehlerzeit = ('00' + fehlerarray[4]).slice(-2) + "." + ('00' + fehlerarray[5]).slice(-2) + "." + ('00' + fehlerarray[6]).slice(-2) + ", " + ('00' + fehlerarray[7]).slice(-2) + ":" + ('00' + fehlerarray[8]).slice(-2);
    var errorcodes = {
      "11": "kein Fehler",
      "701": "Niederdruckstörung",
      "702": "Niederdrucksperre",
      "703": "Frostschutz",
      "704": "Heissgasstörung",
      "705": "Motorschutz VEN",
      "706": "",
      "707": "Codierung WP",
      "708": "Fühler Rücklauf",
      "709": "Fühler Vorlauf",
      "710": "Fühler Heissgas",
      "711": "Fühler Aussentemp.",
      "712": "Fühler Brauchwasser",
      "713": "Fühler WQ-Ein",
      "714": "Heissgas BW",
      "715": "Hochdruck-Abschalt.",
      "716": "Hochdruckstörung",
      "717": "Durchfluss-WQ",
      "718": "Max. Aussentemp.",
      "719": "Min. Aussentemp.",
      "720": "WQ-Temperatur",
      "721": "Niederdruckabschaltung",
      "722": "Tempdiff Heizwasser",
      "723": "Tempdiff Brauchw.",
      "724": "Tempdiff Abtauen",
      "725": "Anlagefehler BW",
      "726": "Fühler Mischkreis 1",
      "727": "Soledruck",
      "728": "Fühler WQ-Aus",
      "729": "Drehfeldfehler",
      "730": "Leistung Ausheizen",
      "731": "",
      "732": "Störung Kühlung",
      "733": "Störung Anode",
      "734": "Störung Anode",
      "735": "Fühler Ext. En",
      "736": "Fühler Solarkollektor",
      "737": "Fühler Solarspeicher",
      "738": "Fühler Mischkreis2",
      "739": "CAN-Fehler: WP fehlt",
      "740": "CAN-Fehler: Timeout",
      "741": "CAN-Fehler: Bus off",
      "742": "CAN-Fehler: Daten",
      "743": "CAN-Fehler: Adresse",
      "744": "",
      "745": "Modem-Fehler"
    };

    var fehlercodetext = errorcodes[fehlercode];
    var fehlertext = fehlercodetext + " " + fehlerzeit;
    return fehlertext;
  } catch (e) {
    adapter.log.warn("setfehlertext - Fehler: " + e);
  }
} //end setfehlertext

function setabschalttext(abschaltinfo) {
  try {
    var abschaltarray = abschaltinfo.split(';');
    var abschaltcode = abschaltarray[3];
    var abschaltzeit = ('00' + abschaltarray[4]).slice(-2) + "." + ('00' + abschaltarray[5]).slice(-2) + "." + ('00' + abschaltarray[6]).slice(-2) + ", " + ('00' + abschaltarray[7]).slice(-2) + ":" + ('00' + abschaltarray[8]).slice(-2);
    var abschaltcodetext;
    switch (abschaltcode) {
      case "010":
        abschaltcodetext = "weniger Waerme, ";
        break;
      case "001":
        abschaltcodetext = "Waermepumpenstoerung, ";
        break;
      case "002":
        abschaltcodetext = "Anlagenstoerung, ";
        break;
    }
    var abschalttext = abschaltcodetext + " " + abschaltzeit;
    return abschalttext;
  } catch (e) {
    adapter.log.warn("setabschalttext - Fehler: " + e);
  }
} //end setabschalttext

function setstatustext(statuscode) {
  var statusa;
  try {
    switch ((statuscode.split(';'))[5]) {
      case "0":
        statusa = "Heizung";
        break;
      case "1":
        statusa = "Warmwasser";
        break;
      case "2":
        statusa = "Schwimmbad";
        break;
      case "3":
        statusa = "EVU-Sperre";
        break;
      case "5":
        statusa = "Bereitschaft";
        break;
      case "4":
        statusa = "Abtauen";
        break;
      default:
        statusa = "Status unklar";
    }
    return statusa;
  } catch (e) {
    adapter.log.warn("statusa - Fehler: " + e);
  }
} //end setstatustext

function toTimeString(totalseconds) {
  try {
    var totalNumberOfSeconds = totalseconds;
    var hours = parseInt(totalNumberOfSeconds / 3600);
    var minutes = parseInt((totalNumberOfSeconds - (hours * 3600)) / 60);
    var seconds = Math.floor((totalNumberOfSeconds - ((hours * 3600) + (minutes * 60))));
    var result = (hours < 10 ? "0" + hours : hours) + "h " + (minutes < 10 ? "0" + minutes : minutes) + "min " + (seconds < 10 ? "0" + seconds : seconds) + "s";
    return result;
  } catch (e) {
    adapter.log.warn("toTimeString - Fehler: " + e);
  }
} //end toTimeString

function restartAdapter() {
  // formerly rewrote the instance object (= restart of the whole adapter, which left stale
  // connections on the RS232-LAN converter). Now only the connection state is reset.
  commWarn('Verbindung zur Luxtronik wird zurückgesetzt');
  pollQueue = [];
  pollfunction = false;
  clientconnection = false;
  clientconnectionerror = 0;
  data1100error = data1800error = data2100error = data3405error = data3505error = data3200error = data3400error = 0;
} // endFunctionRestartAdapter

// If started as allInOne/compact mode => return function to create instance
if (module && module.parent) {
  module.exports = startAdapter;
} else {
  // or start the instance directly
  startAdapter();
} // endElse
