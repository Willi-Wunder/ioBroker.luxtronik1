'use strict';
/**
 * Resilience tests for the connection handling.
 * Uses a fake @iobroker/adapter-core and a mock RS232-LAN converter (plain TCP server),
 * so no ioBroker installation and no heat pump are needed.
 */
const assert = require('assert');
const net = require('net');
const path = require('path');
const EventEmitter = require('events');
const Module = require('module');

const MAIN = process.env.LUX_MAIN || path.join(__dirname, '..', 'main.js');
let record;

class FakeAdapter extends EventEmitter {
    constructor() {
        super();
        this.namespace = 'luxtronik1.0';
        this.config = record.config;
        const noop = () => {};
        this.log = { debug: noop, info: m => record.infos.push(m), warn: m => record.warnings.push(m), error: m => record.errors.push(m) };
    }
    setState(id, val) {
        if (val === undefined || (record.rejectIds && record.rejectIds.includes(id))) return Promise.reject(new Error('undefined is not a valid state value')); // like js-controller
        record.states[id] = val; if (id === 'info.connection') record.conn.push(val);
    }
    setStateChanged(id, val) { this.setState(id, val); }
    setObjectNotExists(id, obj, cb) { record.created[id] = obj; if (cb) cb(); }
    subscribeStates() {}
    getState(id, cb) { if (cb) cb(null, id in record.values ? { val: record.values[id] } : null); }
    getForeignObject(id, cb) { cb(null, {}); }
    getObject(id, cb) { cb(null, { _id: id, common: { min: 0.5, max: 3, step: 0.5, unit: '°C', name: 'old' } }); }
    extendObject(id, obj) { record.extended[id] = obj; }
    setForeignObject() { record.foreignWrites++; }
}

const origLoad = Module._load;
Module._load = function (request, ...rest) {
    if (request === '@iobroker/adapter-core') return { Adapter: FakeAdapter };
    return origLoad.call(this, request, ...rest);
};

function mockConverter(onConn) {
    const stat = { total: 0, open: 0, max: 0 };
    const srv = net.createServer(sock => {
        stat.total++; stat.open++; stat.max = Math.max(stat.max, stat.open);
        sock.on('close', () => stat.open--);
        sock.on('error', () => {});
        sock.resume(); // read incoming data so that a client-side close is noticed
        onConn(sock);
    });
    return new Promise(resolve => srv.listen(0, '127.0.0.1', () => resolve({ srv, stat, port: srv.address().port })));
}

// mock converter that speaks a minimal Luxtronik protocol and records what it receives per connection
function protocolConverter(answerReads) {
    const conns = [];
    const stat = { total: 0, open: 0, max: 0 };
    const srv = net.createServer(sock => {
        const c = { lines: [] };
        conns.push(c);
        stat.total++; stat.open++; stat.max = Math.max(stat.max, stat.open);
        let buf = '';
        sock.on('close', () => stat.open--);
        sock.on('error', () => {});
        sock.on('data', d => {
            buf += d;
            let i;
            while ((i = buf.indexOf('\n')) >= 0) {
                const line = buf.slice(0, i).replace(/\r$/, '');
                buf = buf.slice(i + 1);
                c.lines.push(line);
                if (line === '3400' && answerReads) sock.write('3400;9;10;20;30;40;50;60;70;80;90\r\n');
                if (line === '2100' && answerReads) sock.write('2100;16;500;20;50;50;-20;100;650;50;500;350;-200;-210;1300;20;-200;580\r\n');
                if (line === '999') sock.write('993\r\n999\r\n');
            }
        });
    });
    return new Promise(resolve => srv.listen(0, '127.0.0.1', () => resolve({ srv, stat, conns, port: srv.address().port })));
}

// answer of a Luxtronik 1 to '1800' (the first line is the echo of the request)
const REPLY_1800 = ['1800', '1800;8', '1100;12;252;251;261;234;96;405;470;128;134;750;0;0', '1200;6;0;1;0;1;1;0', '1300;13;0;0;1;1;0;1;0;0;0;0;0;0;0',
    '1400;29;0;0;0;0;0;0;0;0;0;0;0;0;0;0;0;1;31;23;0;0;0;0;7;48;0;0;0;0;0;0', '1450;9;117887176;91192;1292;0;0;0;4610766;0;117887176', '1500;5',
    '1500;1500;6;718;28;6;26;12;10', '1500;1501;6;718;28;6;26;17;5', '1500;1502;6;718;30;7;26;14;7', '1500;1503;6;718;4;8;26;14;22',
    '1500;1504;6;718;15;8;26;14;53', '1500;5', '1600;5', '1600;1600;6;010;11;11;26;15;30', '1600;1601;6;010;11;11;26;16;19',
    '1600;1602;6;010;11;11;26;19;16', '1600;1603;6;010;11;11;26;22;20', '1600;1604;6;010;11;11;26;23;13', '1600;5',
    '1700;12;5; V2.30;1;5;8;9;26;23;41;0,0,0', '1800;8'].join('\r\n') + '\r\n';
// mock that answers '1800' (the first `answers` times) and stays silent otherwise
function converter1800(answers, silent) {
    let n = 0;
    return mockConverter(sock => {
        let buf = '';
        sock.on('data', d => {
            buf += d;
            let i;
            while ((i = buf.indexOf('\n')) >= 0) {
                const line = buf.slice(0, i).replace(/\r$/, '');
                buf = buf.slice(i + 1);
                if (line === '1800') {
                    const k = n++;
                    if (silent ? !silent(k) : k < answers) sock.write(REPLY_1800);
                }
            }
        });
    });
}

// mock that answers all poll requests and records the requests per connection
function fullConverter() {
    const conns = [];
    const answers = {
        '1800': REPLY_1800,
        '2100': '2100;16;500;20;50;50;-20;100;650;50;500;350;-200;-210;1300;20;-200;580\r\n',
        '3400': '3400;9;10;20;30;40;50;60;70;80;90\r\n',
        '3405': '3405;1;1\r\n',
        '3505': '3505;1;1\r\n',
        '3200': '3200;8;6;0;22;0;0;0;0;0\r\n'
    };
    return mockConverter(sock => {
        const c = { lines: [] };
        conns.push(c);
        let buf = '';
        sock.on('data', d => {
            buf += d;
            let i;
            while ((i = buf.indexOf('\n')) >= 0) {
                const line = buf.slice(0, i).replace(/\r$/, '');
                buf = buf.slice(i + 1);
                c.lines.push(line);
                if (answers[line]) sock.write(answers[line]);
            }
        });
    }).then(m => Object.assign(m, { conns, count: req => conns.filter(c => c.lines[0] === req).length }));
}

const sleep = ms => new Promise(r => setTimeout(r, ms));
async function waitFor(cond, ms) {
    const end = Date.now() + ms;
    while (!cond() && Date.now() < end) await sleep(50);
    return cond();
}

function startAdapter(config) {
    if (config.requestGap === undefined) config.requestGap = 300;
    if (config.retryDelay === undefined) config.retryDelay = 300; // default is 10 s, shortened to keep the tests fast
    if (config.settingsEvery === undefined) config.settingsEvery = 1; // default is 5: the tests below ask for all data sets in every cycle
    record = { config, warnings: [], errors: [], states: {}, foreignWrites: 0, extended: {}, created: {}, values: {}, infos: [], conn: [] };
    delete require.cache[require.resolve(MAIN)];
    const adapter = require(MAIN)({});
    adapter.emit('ready');
    return adapter;
}
const unload = a => new Promise(res => a.emit('unload', res));

describe('connection resilience', function () {
    this.timeout(30000);
    let conv;
    afterEach(async () => { if (conv) { conv.srv.close(); conv = null; } });

    it('converter never answers: each cycle repeats the request once, then aborts; no restart, clean unload', async () => {
        conv = await mockConverter(() => {}); // accepts, stays silent
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 300 });
        assert.ok(await waitFor(() => conv.stat.total >= 4, 20000), 'second poll should start, got ' + conv.stat.total);
        await sleep(1500);
        assert.strictEqual(conv.stat.total, 4, 'per cycle: the first request, one repetition, then the cycle is aborted');
        assert.strictEqual(conv.stat.max, 1, 'never more than one open connection');
        assert.strictEqual(record.foreignWrites, 0, 'adapter instance must not be restarted');
        assert.strictEqual(record.states['info.connection'], false);
        assert.ok(record.warnings.some(w => w.includes('Abfrage 1800: Converter verbunden, aber keine')), 'warning names the failure kind');
        assert.strictEqual(record.warnings.filter(w => w.includes('Abfrage 1800')).length, 1, 'only the failed repetition of the first cycle is a warning (first misses are debug messages)');
        assert.strictEqual(record.warnings.filter(w => w.includes('antwortet nicht')).length, 1, 'from the third failed request on: one outage notice, further messages are collected');
        const warnsBefore = record.warnings.length;
        await unload(a);
        const total = conv.stat.total;
        await sleep(1500);
        assert.strictEqual(conv.stat.total, total, 'no activity after unload');
        assert.strictEqual(record.warnings.length, warnsBefore, 'no warnings caused by stopping');
    });

    it('converter drops every connection immediately: no overlap, no restart', async () => {
        conv = await mockConverter(sock => sock.destroy());
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 300 });
        assert.ok(await waitFor(() => conv.stat.total >= 6, 15000), 'got ' + conv.stat.total);
        assert.strictEqual(conv.stat.max, 1);
        assert.strictEqual(record.foreignWrites, 0);
        await unload(a);
    });

    it('converter sends garbage: handlers cope, chain continues', async () => {
        conv = await mockConverter(sock => { sock.write('garbage\r\n'); setTimeout(() => sock.end(), 50); });
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 300 });
        assert.ok(await waitFor(() => conv.stat.total >= 6, 15000), 'got ' + conv.stat.total);
        assert.strictEqual(conv.stat.max, 1);
        assert.notStrictEqual(record.states['info.connection'], true);
        await unload(a);
    });

    it('several control commands while the device is slow: never two connections at once, no reset', async function () {
        this.timeout(80000);
        conv = await mockConverter(() => {}); // accepts, stays silent
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 6000 });
        const ns = 'luxtronik1.0.';
        // a user changes four settings at once while a poll cycle is running
        ['control.BWs', 'control.ModusWW', 'control.ModusHeizung', 'control.HystBWs'].forEach(id => a.emit('stateChange', ns + id, { val: 1, ack: false }));
        assert.ok(await waitFor(() => conv.stat.total >= 5, 60000), 'poll request + 4 commands expected, got ' + conv.stat.total);
        await sleep(1000);
        assert.strictEqual(conv.stat.max, 1, 'commands and polls must never overlap');
        assert.ok(!record.warnings.some(w => w.includes('zurückgesetzt')), 'waiting commands must not trigger a reset: ' + record.warnings.filter(w => w.includes('zurückgesetzt')));
        await unload(a);
    });

    it('heating curve change: read - write - read on separate connections, dataset built from the freshly read values', async function () {
        this.timeout(60000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        a.emit('stateChange', 'luxtronik1.0.control.AbwRLs', { val: 2, ack: false, from: 'system.adapter.javascript.0' });
        assert.ok(await waitFor(() => conv.conns.filter(c => c.lines.length).length >= 4 && conv.conns.some(c => c.lines.includes('999')), 40000), 'expected poll, read, write, read; conns=' + JSON.stringify(conv.conns.map(c => c.lines)) + ' warn=' + JSON.stringify(record.warnings.slice(0, 6)));
        await sleep(1500);
        assert.strictEqual(conv.stat.max, 1, 'never two connections at once');
        const write = conv.conns.find(c => c.lines[0] === '3401');
        assert.ok(write, 'a write connection exists');
        assert.strictEqual(write.lines[1], '3401;9;20;20;30;40;50;60;70;80;90', 'value 2 -> 20 at position 2, all other values from the read');
        assert.ok(record.infos.includes('Steuerbefehl control.AbwRLs = 2 (von system.adapter.javascript.0)'), 'the sender of the command is logged: ' + JSON.stringify(record.infos));
        assert.ok(record.infos.includes('Schreibe an Luxtronik: 3401;9;20;20;30;40;50;60;70;80;90'), 'written data set is logged at info level: ' + JSON.stringify(record.infos));
        const idx = conv.conns.indexOf(write);
        assert.strictEqual(conv.conns[idx - 1].lines[0], '3400', 'read before the write');
        assert.strictEqual(conv.conns[idx + 1].lines[0], '3400', 'read after the write');
        await unload(a);
    });

    it('heating curve change while the device does not answer the read: nothing is written', async function () {
        this.timeout(60000);
        conv = await protocolConverter(false);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 1000 });
        a.emit('stateChange', 'luxtronik1.0.control.AbwRLs', { val: 2, ack: false });
        assert.ok(await waitFor(() => record.warnings.some(w => w.includes('Heizkurve nicht geändert')), 30000), 'user is told that nothing was sent');
        await sleep(2500);
        assert.ok(!conv.conns.some(c => c.lines.includes('3401')), 'no write without fresh data');
        await unload(a);
    });

    it('invalid set value is rejected, valid heating curve value is written', async function () {
        this.timeout(60000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        a.emit('stateChange', 'luxtronik1.0.control.BWs', { val: 'abc', ack: false });
        assert.ok(record.warnings.some(w => w.includes('Ungültiger Wert')), 'invalid value is reported');
        a.emit('stateChange', 'luxtronik1.0.control.EndpunktHK', { val: 40.04, ack: false });
        assert.strictEqual(record.warnings.filter(w => w.includes('Ungültiger Wert')).length, 2, '40.04 is not a multiple of 0.5');
        a.emit('stateChange', 'luxtronik1.0.control.EndpunktHK', { val: 40, ack: false });
        assert.ok(await waitFor(() => conv.conns.some(c => c.lines.includes('999')), 40000), 'write sequence finished');
        assert.ok(conv.conns.some(c => c.lines.includes('3401;9;10;400;30;40;50;60;70;80;90')), '40 -> 400, got ' + JSON.stringify(conv.conns.map(c => c.lines)));
        assert.ok(!conv.conns.some(c => c.lines.some(l => /NaN|abc/.test(l))), 'nothing invalid was sent');
        await unload(a);
    });

    it('heating curve: limits of the controller are enforced (end point 20-70, parallel shift 5-35, night setback -15-0, return deviation -5-5, steps of 0.5)', async function () {
        this.timeout(60000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        const bad = [['EndpunktHK', 19.5], ['EndpunktHK', 70.5], ['EndpunktHK', 40.2], ['ParaVHK', 4.5], ['ParaVHK', 35.5], ['NachtAbs', 0.5], ['NachtAbs', -15.5], ['NachtAbs', -2.25], ['AbwRLs', 5.5], ['AbwRLs', -6]];
        bad.forEach(b => a.emit('stateChange', 'luxtronik1.0.control.' + b[0], { val: b[1], ack: false }));
        assert.strictEqual(record.warnings.filter(w => w.includes('Ungültiger Wert')).length, bad.length, 'every invalid value is rejected');
        const good = [['EndpunktHK', 20], ['EndpunktHK', 70], ['ParaVHK', 5], ['ParaVHK', 35], ['NachtAbs', 0], ['NachtAbs', -15], ['AbwRLs', -5], ['AbwRLs', 5], ['AbwRLs', 0.5]];
        good.forEach(g => a.emit('stateChange', 'luxtronik1.0.control.' + g[0], { val: g[1], ack: false }));
        assert.strictEqual(record.warnings.filter(w => w.includes('Ungültiger Wert')).length, bad.length, 'no further warning, the limits themselves are valid');
        await unload(a);
    });

    it('operating modes: only whole numbers 0-4 are sent', async function () {
        this.timeout(60000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        const bad = [['ModusWW', 5], ['ModusWW', -1], ['ModusWW', 'abc'], ['ModusWW', 1.5], ['ModusHeizung', 224], ['ModusHeizung', true]];
        bad.forEach(b => a.emit('stateChange', 'luxtronik1.0.control.' + b[0], { val: b[1], ack: false }));
        assert.strictEqual(record.warnings.filter(w => w.includes('Ungültiger Wert')).length, bad.length, 'every invalid mode is rejected');
        a.emit('stateChange', 'luxtronik1.0.control.ModusWW', { val: 3, ack: false });
        assert.ok(await waitFor(() => conv.conns.some(c => c.lines.includes('999')), 40000), 'valid value is written');
        const writes = conv.conns.filter(c => c.lines[0] === '3506');
        assert.strictEqual(writes.length, 1, 'only the valid command was sent');
        assert.strictEqual(writes[0].lines[1], '3506;1;3');
        await unload(a);
    });

    it('switching times: only hh:mm from 00:00 to 24:00 are sent', async function () {
        this.timeout(60000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        const ids = ['Start1', 'Ende1', 'Start2', 'Ende2'].map(n => 'control.SchaltzWoBW.' + n);
        const send = () => a.emit('stateChange', 'luxtronik1.0.control.SchaltzWoBW.senden', { val: true, ack: false });
        ids.forEach(id => { record.values[id] = '00:00'; });
        record.values[ids[1]] = '25:00'; send();
        record.values[ids[1]] = '12:60'; send();
        record.values[ids[1]] = 'ab:cd'; send();
        record.values[ids[1]] = 1200; send();
        record.values[ids[1]] = '24:30'; send();
        delete record.values[ids[3]]; record.values[ids[1]] = '22:00'; send();
        await sleep(300);
        assert.strictEqual(record.warnings.filter(w => w.includes('Ungültige Schaltzeit')).length, 5, 'invalid values: ' + JSON.stringify(record.warnings));
        assert.strictEqual(record.warnings.filter(w => w.includes('kann nicht gelesen werden')).length, 1, 'missing state is reported');
        assert.ok(!conv.conns.some(c => c.lines.includes('3201')), 'nothing sent so far');
        record.values[ids[0]] = '06:00'; record.values[ids[1]] = '22:00'; record.values[ids[2]] = '00:00'; record.values[ids[3]] = '24:00'; send();
        assert.ok(await waitFor(() => conv.conns.some(c => c.lines.includes('999')), 40000), 'valid times are written');
        const w = conv.conns.filter(c => c.lines[0] === '3201');
        assert.strictEqual(w.length, 1);
        assert.strictEqual(w[0].lines[1], '3201;8;6;0;22;0;0;0;24;0');
        await unload(a);
    });

    it('date and time: only valid values are sent', async function () {
        this.timeout(60000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        const send = () => a.emit('stateChange', 'luxtronik1.0.control.Zeit.senden', { val: true, ack: false });
        const set = (d, w, t) => { record.values['control.Zeit.datum'] = d; record.values['control.Zeit.dow'] = w; record.values['control.Zeit.uhrzeit'] = t; };
        set('31.13.26', 6, '14:30:15'); send();
        set('12.12.26', 7, '14:30:15'); send();
        set('12.12.26', 6, '24:00:00'); send();
        set('12.12.26', 6, '14:30:61'); send();
        set(12, 6, '14:30:15'); send();
        await sleep(300);
        assert.strictEqual(record.warnings.filter(w => /Ungültig/.test(w)).length, 5, 'invalid values: ' + JSON.stringify(record.warnings));
        assert.ok(!conv.conns.some(c => c.lines.includes('2701')), 'nothing sent so far');
        set('12.12.26', 6, '14:30:15'); send();
        assert.ok(await waitFor(() => conv.conns.some(c => c.lines.includes('999')), 40000), 'valid time is written');
        const w = conv.conns.filter(c => c.lines[0] === '2701');
        assert.strictEqual(w.length, 1);
        assert.strictEqual(w[0].lines[1], '2701;7;26;12;12;6;14;30;15');
        await unload(a);
    });

    it('only the newest command per data point is written: waiting older commands are dropped', async function () {
        this.timeout(90000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        const emit = (id, v) => a.emit('stateChange', 'luxtronik1.0.control.' + id, { val: v, ack: false });
        emit('ModusWW', 1); // starts at once and keeps the connection busy
        emit('HystBWs', 5); emit('HystBWs', 6); emit('HystBWs', 7); // 5 and 6 are overtaken while waiting
        assert.ok(await waitFor(() => conv.conns.filter(c => c.lines[0] === '2101').length >= 1 && conv.conns.some(c => c.lines.includes('999') && c.lines[0] === '2101'), 60000), 'newest value is written');
        await sleep(2500);
        const writes = conv.conns.filter(c => c.lines[0] === '2101');
        assert.strictEqual(writes.length, 1, 'only one write, got ' + JSON.stringify(writes.map(w => w.lines[1])));
        assert.strictEqual(writes[0].lines[1], '2101;16;500;20;50;50;-20;100;650;70;500;350;-200;-210;1300;20;-200;580', 'hot water hysteresis 7');
        assert.strictEqual(conv.conns.filter(c => c.lines[0] === '3506').length, 1, 'the running command was finished');
        assert.strictEqual(record.infos.filter(m => m.includes('verworfen')).length, 2, 'dropped commands are logged: ' + JSON.stringify(record.infos));
        assert.ok(record.infos.some(m => m.includes('control.HystBWs = 5 verworfen, neuerer Wert 7 folgt')), JSON.stringify(record.infos));
        assert.strictEqual(conv.stat.max, 1, 'never two connections at once');
        await unload(a);
    });

    it('an invalid value does not replace a waiting valid command', async function () {
        this.timeout(90000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        const emit = (id, v) => a.emit('stateChange', 'luxtronik1.0.control.' + id, { val: v, ack: false });
        emit('ModusWW', 1);
        emit('HystBWs', 4); emit('HystBWs', 99);
        assert.strictEqual(record.warnings.filter(w => w.includes('Ungültiger Wert')).length, 1, 'invalid value is rejected');
        assert.ok(await waitFor(() => conv.conns.some(c => c.lines[0] === '2101' && c.lines.includes('999')), 60000), 'valid value is written');
        const writes = conv.conns.filter(c => c.lines[0] === '2101');
        assert.strictEqual(writes.length, 1);
        assert.strictEqual(writes[0].lines[1], '2101;16;500;20;50;50;-20;100;650;40;500;350;-200;-210;1300;20;-200;580', 'hot water hysteresis 4');
        assert.ok(!record.infos.some(m => m.includes('verworfen')), 'nothing was dropped');
        await unload(a);
    });

    it('commands for different data points do not drop each other', async function () {
        this.timeout(120000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        const emit = (id, v) => a.emit('stateChange', 'luxtronik1.0.control.' + id, { val: v, ack: false });
        emit('ModusWW', 1); emit('HystBWs', 4); emit('HystHKs', 1); emit('ModusHeizung', 2);
        assert.ok(await waitFor(() => conv.conns.filter(c => c.lines[0] === '2101').length >= 2 && conv.conns.some(c => c.lines[0] === '3406') && conv.conns.some(c => c.lines[0] === '3506'), 100000), 'all four commands are written, got ' + JSON.stringify(conv.conns.map(c => c.lines[0])));
        assert.ok(!record.infos.some(m => m.includes('verworfen')), 'nothing was dropped');
        assert.strictEqual(conv.stat.max, 1, 'never two connections at once');
        await unload(a);
    });

    it('hot water target: whole degrees 30-65 only', async function () {
        this.timeout(60000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        [47.5, 29, 66, 0].forEach(v => a.emit('stateChange', 'luxtronik1.0.control.BWs', { val: v, ack: false }));
        assert.strictEqual(record.warnings.filter(w => w.includes('Ungültiger Wert')).length, 4, 'all four rejected');
        a.emit('stateChange', 'luxtronik1.0.control.BWs', { val: 47, ack: false });
        assert.ok(await waitFor(() => conv.conns.some(c => c.lines.includes('999')), 40000), 'valid value is written');
        const writes = conv.conns.filter(c => c.lines[0] === '3501');
        assert.strictEqual(writes.length, 1);
        assert.strictEqual(writes[0].lines[1], '3501;1;470');
        await unload(a);
    });

    it('existing objects get range, step, unit and name of the controller', async function () {
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 1000 });
        await sleep(200);
        assert.strictEqual(record.extended['control.BWs'].common.step, 1);
        assert.strictEqual(record.extended['control.HystBWs'].common.step, 1);
        assert.strictEqual(record.extended['control.HystBWs'].common.min, 1);
        assert.strictEqual(record.extended['control.HystHKs'].common.step, 0.5);
        assert.strictEqual(record.extended['control.EndpunktHK'].common.min, 20);
        assert.strictEqual(record.extended['control.ParaVHK'].common.max, 35);
        assert.strictEqual(record.extended['control.NachtAbs'].common.min, -15);
        assert.strictEqual(record.extended['control.AbwRLs'].common.max, 5);
        await unload(a);
    });

    it('hysteresis: limits of the controller are enforced (hot water whole degrees 1-30, heating 0.5-3 in 0.5 steps)', async function () {
        this.timeout(60000);
        conv = await protocolConverter(true);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000 });
        const bad = [['HystBWs', 5.5], ['HystBWs', 0], ['HystBWs', 31], ['HystHKs', 0.25], ['HystHKs', 3.5], ['HystHKs', 0]];
        bad.forEach(b => a.emit('stateChange', 'luxtronik1.0.control.' + b[0], { val: b[1], ack: false }));
        assert.strictEqual(record.warnings.filter(w => w.includes('Ungültiger Wert')).length, bad.length, 'every invalid value is rejected');
        a.emit('stateChange', 'luxtronik1.0.control.HystBWs', { val: 6, ack: false });
        assert.ok(await waitFor(() => conv.conns.some(c => c.lines.includes('999')), 40000), 'valid value is written');
        await sleep(500);
        const writes = conv.conns.filter(c => c.lines[0] === '2101');
        assert.strictEqual(writes.length, 1, 'only the valid command was sent');
        assert.strictEqual(writes[0].lines[1], '2101;16;500;20;50;50;-20;100;650;60;500;350;-200;-210;1300;20;-200;580', 'hot water hysteresis 6 -> 60 at position 9, other values unchanged');
        await unload(a);
    });

    it('default pause between two requests is 2 s (the controller gets time between requests)', async function () {
        this.timeout(30000);
        const times = [];
        conv = await mockConverter(sock => { times.push(Date.now()); sock.destroy(); });
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 3000, requestGap: 2000 });
        assert.ok(await waitFor(() => times.length >= 3, 15000), 'three requests, got ' + times.length);
        assert.ok(times[1] - times[0] >= 1900, 'pause 1: ' + (times[1] - times[0]));
        assert.ok(times[2] - times[1] >= 1900, 'pause 2: ' + (times[2] - times[1]));
        await unload(a);
    });

    it('info.connection: a missing answer of a later request does not change it (scripts listening to it stay quiet)', async function () {
        this.timeout(60000);
        conv = await converter1800(1000); // 1800 is always answered, everything else is silent
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 500 });
        assert.ok(await waitFor(() => record.conn.includes(true), 10000), 'connection turns true after the first complete 1800 data set');
        assert.ok(await waitFor(() => record.states['info.timeouts_heute'] >= 2, 25000), 'two failing cycles (2100 gets no answer), counter: ' + record.states['info.timeouts_heute']);
        assert.deepStrictEqual(record.conn, [false, true], 'info.connection changed only once, history: ' + JSON.stringify(record.conn));
        await unload(a);
    });

    it('info.connection turns false only after three failed 1800 requests in a row', async function () {
        this.timeout(80000);
        conv = await converter1800(1); // only the first 1800 is answered
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 500 });
        assert.ok(await waitFor(() => record.conn.includes(true), 10000), 'connection turns true');
        assert.ok(await waitFor(() => record.warnings.filter(w => w.includes('Abfrage 1800')).length >= 1, 25000), 'first failing cycle (request and repetition)');
        assert.strictEqual(record.conn[record.conn.length - 1], true, 'one failing cycle is not enough');
        assert.ok(await waitFor(() => record.conn.length >= 3, 30000), 'third failed 1800 request: connection turns false, history: ' + JSON.stringify(record.conn));
        assert.deepStrictEqual(record.conn, [false, true, false]);
        await unload(a);
    });

    it('longer outage: one notice, then quiet; recovery is reported', async function () {
        this.timeout(120000);
        // answered: request 0 and from request 7 on; requests 1-6 (three failed cycles) are silent
        conv = await converter1800(0, k => k >= 1 && k <= 6);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 400 });
        assert.ok(await waitFor(() => record.infos.some(m => m.includes('wiederhergestellt')), 90000), 'recovery is reported; infos: ' + JSON.stringify(record.infos) + ' conn: ' + JSON.stringify(record.conn));
        assert.deepStrictEqual(record.conn, [false, true, false, true], 'connection history ' + JSON.stringify(record.conn));
        assert.strictEqual(record.warnings.filter(w => w.includes('antwortet nicht')).length, 1, 'one outage notice');
        const outageWarnings = record.warnings.filter(w => w.includes('Abfrage 1800') || w.includes('antwortet nicht') || w.includes('Achtung, mehrfach unvollständiger Datensatz 1800'));
        assert.ok(outageWarnings.length <= 2, 'few warnings about the 1800 outage, got: ' + JSON.stringify(outageWarnings));
        await unload(a);
    });

    it('settings are read only every n-th poll cycle, the live values in every cycle', async function () {
        this.timeout(60000);
        conv = await fullConverter();
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 1000, settingsEvery: 3 });
        assert.ok(await waitFor(() => conv.count('1800') >= 3, 40000), 'three cycles, 1800 requested ' + conv.count('1800') + ' times');
        await sleep(1500);
        assert.strictEqual(conv.count('2100'), 1, 'settings 2100 only in the first of three cycles, got ' + conv.count('2100'));
        assert.strictEqual(conv.count('3200'), 1);
        assert.ok(record.states['info.connection'] === true);
        assert.strictEqual(record.warnings.length, 0, 'no warnings: ' + JSON.stringify(record.warnings));
        await unload(a);
    });

    it('a settings request without answer is only a debug message and is counted; no reset of the connection', async function () {
        this.timeout(60000);
        conv = await converter1800(1000); // 1800 is always answered, the settings are silent
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 500 });
        assert.ok(await waitFor(() => record.states['info.timeouts_heute'] >= 2, 25000), 'unanswered requests are counted');
        assert.ok(!record.warnings.some(w => w.includes('Abfrage 2100')), 'no warning for the first 15 minutes: ' + JSON.stringify(record.warnings));
        assert.ok(!record.warnings.some(w => w.includes('zurückgesetzt') || w.includes('unvollständiger Datensatz')), 'no reset: ' + JSON.stringify(record.warnings));
        assert.ok(/ - 2100$/.test(record.states['info.letzter_timeout']), 'last timeout names the request: ' + record.states['info.letzter_timeout']);
        assert.ok(record.created['info.timeouts_heute'] && record.created['info.timeouts_gestern'] && record.created['info.letzter_timeout'], 'statistic states are created');
        await unload(a);
    });

    it('hot water target without confirmation is repeated after 10 s and reported', async function () {
        this.timeout(80000);
        conv = await protocolConverter(true); // does not answer the read-back of 3501
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 600000, socketTimeout: 2200 });
        a.emit('stateChange', 'luxtronik1.0.control.BWs', { val: 47, ack: false, from: 'system.adapter.javascript.0' });
        const writes = () => conv.conns.filter(c => c.lines[1] === '3501;1;470').length;
        assert.ok(await waitFor(() => writes() >= 2, 60000), 'the value is written again, writes: ' + writes() + ' infos: ' + JSON.stringify(record.infos));
        assert.ok(record.infos.some(m => m.includes('nicht bestätigt')), 'the user can see why: ' + JSON.stringify(record.infos));
        assert.strictEqual(conv.stat.max, 1, 'never two connections at once');
        await unload(a);
    });

    // answer of 1800 with a garbled/truncated line, like the controller sends it while it is starting up
    function mockGarbled(lineIndex, replacement) {
        const lines = REPLY_1800.split('\r\n');
        lines[lineIndex] = replacement;
        const reply = lines.join('\r\n');
        return mockConverter(sock => {
            let buf = '';
            sock.on('data', d => {
                buf += d;
                if (/1800\r?\n/.test(buf)) { buf = ''; sock.write(reply); }
            });
        });
    }

    it('truncated 1800 answer (too few fields) is rejected: no crash, no values, connection not reported as OK', async function () {
        this.timeout(30000);
        let rejected = 0;
        const onRej = () => rejected++;
        process.on('unhandledRejection', onRej);
        conv = await mockGarbled(6, '1450;9;117887176;91192'); // operating hours line cut off
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 500 });
        assert.ok(await waitFor(() => record.warnings.some(w => w.includes('Antwort 1800 unvollständig')), 15000), 'warning names the reason; warnings: ' + JSON.stringify(record.warnings));
        await sleep(500);
        process.removeListener('unhandledRejection', onRej);
        assert.strictEqual(rejected, 0, 'no unhandled rejection');
        assert.ok(!('temperaturen.VL' in record.states), 'no value of the broken data set is written');
        assert.ok(!record.conn.includes(true), 'info.connection must not turn true: ' + JSON.stringify(record.conn));
        assert.ok(record.warnings.some(w => w.includes('hat nur 4 statt 11 Felder')), 'reason is readable: ' + JSON.stringify(record.warnings));
        await unload(a);
    });

    it('1800 answer with garbage instead of numbers is rejected', async function () {
        this.timeout(30000);
        conv = await mockGarbled(2, '1100;12;252;251;26#;234;96;405;470;128;134;750;0;0');
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 500 });
        assert.ok(await waitFor(() => record.warnings.some(w => w.includes('ist keine Zahl')), 15000), 'warnings: ' + JSON.stringify(record.warnings));
        assert.ok(!('temperaturen.VL' in record.states));
        await unload(a);
    });

    it('a complete 1800 answer is still processed (guard against a too strict check)', async function () {
        this.timeout(30000);
        conv = await converter1800(1000);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 500 });
        assert.ok(await waitFor(() => record.conn.includes(true), 10000), 'connection turns true');
        assert.strictEqual(record.states['temperaturen.VL'], 25.2);
        assert.strictEqual(record.states['betriebsstunden.Imp1'], '91192');
        await unload(a);
    });

    it('a value refused by the database does not terminate the adapter', async function () {
        this.timeout(30000);
        let rejected = 0;
        const onRej = () => rejected++;
        process.on('unhandledRejection', onRej);
        conv = await converter1800(1000);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 500 });
        record.rejectIds = ['status.WPtyp'];
        assert.ok(await waitFor(() => record.warnings.some(w => w.includes('status.WPtyp konnte nicht gesetzt werden')), 10000), 'warning; warnings: ' + JSON.stringify(record.warnings));
        await sleep(300);
        process.removeListener('unhandledRejection', onRej);
        assert.strictEqual(rejected, 0, 'no unhandled rejection');
        assert.ok(record.conn.includes(true), 'the other values are still processed');
        await unload(a);
    });

    // like the real controller after a restart: start-up messages in front of the echo, or the rest of an earlier answer
    function mockNoisy(prefix, splitAfter, delay) {
        const reply = prefix + REPLY_1800;
        const cut = reply.indexOf(splitAfter) + splitAfter.length;
        return mockConverter(sock => {
            let buf = '';
            sock.on('data', d => {
                buf += d;
                if (/1800\r?\n/.test(buf)) {
                    buf = '';
                    sock.write(reply.slice(0, cut));
                    setTimeout(() => { if (!sock.destroyed) sock.write(reply.slice(cut)); }, delay);
                }
            });
        });
    }

    it('start-up messages of the controller in front of the answer: the closing line of the echo does not end the request early', async function () {
        this.timeout(30000);
        const boot = 'Reading digital inputs ...OK\r\nSystem OK - starting program\r\nProgram is running\r\nAIT-Diagnose\r\n';
        conv = await mockNoisy(boot, '1100;12;252;251;26', 400); // the answer arrives in two parts, the first ends inside the 1100 line
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 3000 });
        assert.ok(await waitFor(() => record.conn.includes(true), 10000), 'complete answer is processed; warnings: ' + JSON.stringify(record.warnings));
        assert.strictEqual(record.states['temperaturen.VL'], 25.2);
        assert.strictEqual(record.states['betriebsstunden.Imp1'], '91192');
        assert.ok(!record.warnings.some(w => w.includes('unvollständig')), 'no warning: ' + JSON.stringify(record.warnings));
        await unload(a);
    });

    it('rest of an earlier answer in front of the echo is ignored', async function () {
        this.timeout(30000);
        conv = await mockNoisy('3;275;192;21;396;470;58;67;750;0;0\r\n1200;6;0;1;0;1;1;0\r\n', '1800;8\r\n1100', 0);
        const a = startAdapter({ host: '127.0.0.1', port: conv.port, pollInterval: 10000, socketTimeout: 3000 });
        assert.ok(await waitFor(() => record.conn.includes(true), 10000), 'complete answer is processed; warnings: ' + JSON.stringify(record.warnings));
        assert.strictEqual(record.states['temperaturen.VL'], 25.2);
        await unload(a);
    });

    it('invalid port: logs an error and does not crash', async () => {
        const a = startAdapter({ host: '127.0.0.1', port: 0, pollInterval: 10000 });
        await sleep(300);
        assert.strictEqual(record.errors.length, 1);
        await unload(a);
    });
});
