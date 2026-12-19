const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

function loadListUtils() {
    const context = { window: {}, document: { addEventListener() {} }, URL, URLSearchParams, Map, Set };
    vm.runInNewContext(fs.readFileSync(path.join(__dirname, '../../main/resources/static/js/list-utils.js'), 'utf8'), context);
    return context;
}

// Minimal stand-in for the catalog table: rows of cells with data-col, the share cells and a footer row.
function fakeTable(rows) {
    const cells = [];
    function makeRow(section, values) {
        const row = { cells: [] };
        row.querySelector = selector => {
            const col = /data-col="([^"]+)"/.exec(selector)[1];
            return row.cells.find(cell => cell.dataset.col === col) || null;
        };
        function add(dataset, text) {
            const cell = { dataset, textContent: text, parentElement: row, closest: tag => (tag === section ? {} : null) };
            row.cells.push(cell);
            cells.push({ section, cell });
        }
        if (values) {
            add({ col: 'artists' }, String(values.artists));
            add({ col: 'time', seconds: String(values.seconds) }, 'ignored');
        }
        add({ col: 'shareartists', shareOf: 'artists' }, '-');
        add({ col: 'sharetime', shareOf: 'time' }, '-');
        return row;
    }
    const bodyRows = rows.map(values => makeRow('tbody', values));
    const footRow = makeRow('tfoot', null);
    return {
        bodyRows,
        footRow,
        querySelectorAll(selector) {
            if (selector === 'td[data-share-of]') {
                return cells.filter(entry => 'shareOf' in entry.cell.dataset).map(entry => entry.cell);
            }
            const col = /^tbody td\[data-col="([^"]+)"\]$/.exec(selector)[1];
            return cells.filter(entry => entry.section === 'tbody' && entry.cell.dataset.col === col).map(entry => entry.cell);
        }
    };
}

const share = (row, col) => row.cells.find(cell => cell.dataset.col === col).textContent;

test('share columns show each row as a percentage of the column total', () => {
    const utils = loadListUtils();
    const table = fakeTable([
        { artists: 30, seconds: 7200 },
        { artists: 10, seconds: 0 },
        { artists: 60, seconds: 2400 }
    ]);
    utils.computeCatalogTableShares(table);

    assert.deepEqual(table.bodyRows.map(row => share(row, 'shareartists')), ['30.0%', '10.0%', '60.0%']);
    assert.deepEqual(table.bodyRows.map(row => share(row, 'sharetime')), ['75.0%', '0.0%', '25.0%']);
    assert.equal(share(table.footRow, 'shareartists'), '100.0%');
    assert.equal(share(table.footRow, 'sharetime'), '100.0%');
});

test('tiny shares stay visible and an all-zero column shows a dash', () => {
    const utils = loadListUtils();
    assert.equal(utils.formatCatalogShare(1, 5000), '<0.1%');
    assert.equal(utils.formatCatalogShare(0, 5000), '0.0%');
    assert.equal(utils.formatCatalogShare(0, 0), '-');

    const table = fakeTable([{ artists: 0, seconds: 0 }]);
    utils.computeCatalogTableShares(table);
    assert.equal(share(table.bodyRows[0], 'shareartists'), '-');
    assert.equal(share(table.footRow, 'sharetime'), '-');
});

test('split bars show the gender share of a row or its volume against the largest row', () => {
    const utils = loadListUtils();
    const row = utils.parseCatalogSplitValues('60,30,10');
    assert.deepEqual(JSON.parse(JSON.stringify(row)), { male: 60, female: 30, other: 10, total: 100 });
    assert.deepEqual(JSON.parse(JSON.stringify(utils.catalogSplitWidths(row, 'share', 400))), { male: 60, female: 30, other: 10 });
    assert.deepEqual(JSON.parse(JSON.stringify(utils.catalogSplitWidths(row, 'volume', 400))), { male: 15, female: 7.5, other: 2.5 });

    const empty = utils.parseCatalogSplitValues('');
    assert.equal(empty.total, 0);
    assert.deepEqual(JSON.parse(JSON.stringify(utils.catalogSplitWidths(empty, 'share', 0))), { male: 0, female: 0, other: 0 });
    assert.match(utils.describeCatalogSplit(row, 'plays'), /^Plays: Male 60 \(60\.0%\), Female 30 \(30\.0%\), Other \/ unknown 10 \(10\.0%\)$/);
    assert.match(utils.describeCatalogSplit(utils.parseCatalogSplitValues('7200,3600,0'), 'time'), /Male 2h 0m/);
});

test('the First N limit sets or clears top and returns to the first page', () => {
    const utils = loadListUtils();
    const base = 'http://localhost/artists?genre=3&page=4&top=10';
    assert.equal(utils.buildListLimitUrl(base, ' 50 ').search, '?genre=3&top=50');
    assert.equal(utils.buildListLimitUrl(base, '').search, '?genre=3');
    assert.equal(utils.buildListLimitUrl(base, '0').search, '?genre=3');
    assert.equal(utils.buildListLimitUrl(base, '999999').searchParams.get('top'), '10000');
});

// Header cells plus band cells, enough for the column group shading.
function fakeShadeTable(bands, cols) {
    const cells = cols.map(col => {
        const cell = { dataset: { col }, attrs: {} };
        cell.setAttribute = (name, value) => { cell.attrs[name] = value; };
        cell.removeAttribute = name => { delete cell.attrs[name]; };
        return cell;
    });
    const bandCells = bands.map(([cls, bandCols]) => ({
        dataset: { bandCols },
        classList: { contains: name => name === cls }
    }));
    return {
        querySelectorAll(selector) {
            if (selector === 'thead th.band') return bandCells;
            return cells;
        },
        shadeOf: col => cells.find(cell => cell.dataset.col === col).attrs['data-shade'] || '-'
    };
}

test('every other column pair is shaded with its band tone and re-alternates around hidden columns', () => {
    const utils = loadListUtils();
    const cols = ['rank', 'name', 'split', 'artists', 'shareartists', 'albums', 'sharealbums', 'primary', 'legacy',
        'time', 'mcartists', 'maleartist', 'mcalbums', 'malealbum', 'wdays', 'wweeks'];
    const table = fakeShadeTable([
        ['band-blank', 'rank name'],
        ['band-blank', 'split'],
        ['band-catalog', 'artists shareartists albums sharealbums primary legacy time'],
        ['band-male', 'mcartists maleartist mcalbums malealbum'],
        ['band-winning', 'wdays wweeks']
    ], cols);

    utils.shadeCatalogColumnGroups(table, []);
    assert.deepEqual(cols.map(table.shadeOf), ['-', '-', '-', '-', '-', 'catalog', 'catalog', '-', '-',
        'catalog', '-', '-', 'male', 'male', '-', 'winning']);

    utils.shadeCatalogColumnGroups(table, ['albums', 'sharealbums']);
    assert.deepEqual(['albums', 'primary', 'legacy', 'time', 'mcartists'].map(table.shadeOf),
        ['-', 'catalog', 'catalog', '-', 'male']);
});
