const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

function loadLines() {
    const context = {};
    vm.runInNewContext(fs.readFileSync(path.join(__dirname, '../../main/resources/static/js/period-chart-lines.js'), 'utf8'), context);
    return context.periodChartLines;
}

function memoryStorage(initial = {}) {
    const items = { ...initial };
    return {
        items,
        getItem: key => (key in items ? items[key] : null),
        setItem: (key, value) => { items[key] = String(value); },
        removeItem: key => { delete items[key]; }
    };
}

test('toggling adds a line below a position, keeps lists apart and removes it again', () => {
    const storage = memoryStorage();
    const store = loadLines().createStore(storage, 'pdLines:yearly:2025');
    assert.equal(store.toggle('song', 20), true);
    assert.equal(store.toggle('song', 12), true);
    assert.equal(store.toggle('album', 3), true);
    assert.deepEqual(Array.from(store.positions('song')), [12, 20]);
    assert.equal(store.has('album', 12), false);
    assert.deepEqual(JSON.parse(storage.items['pdLines:yearly:2025']), { song: [12, 20], album: [3] });

    assert.equal(store.toggle('song', 20), false);
    assert.equal(store.has('song', 20), false);
    store.toggle('song', 12);
    store.toggle('album', 3);
    assert.equal('pdLines:yearly:2025' in storage.items, false, 'no lines left means nothing stored');
});

test('saved lines come back per period and broken data starts empty', () => {
    const storage = memoryStorage({ 'pdLines:yearly:2025': '{"song":[25]}', 'pdLines:yearly:2024': 'not json' });
    const lines = loadLines();
    assert.equal(lines.createStore(storage, 'pdLines:yearly:2025').has('song', 25), true);
    assert.deepEqual(Array.from(lines.createStore(storage, 'pdLines:yearly:2024').positions('song')), []);
    assert.deepEqual(Array.from(lines.createStore(storage, 'pdLines:seasonal:2025-Fall').positions('song')), []);
});
