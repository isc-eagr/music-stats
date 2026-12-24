const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

function loadFilters(search) {
    let destination;
    const window = { location: { search, pathname: '/charts/weekly/overview', assign: value => { destination = value; } } };
    const document = {
        addEventListener() {},
        querySelectorAll: () => ['artist', 'totalChartSpan'].map(filterName => ({ dataset: { filterName } }))
    };
    vm.runInNewContext(fs.readFileSync(path.join(__dirname, '../../main/resources/static/js/overview-filters.js'), 'utf8'), { window, document, URLSearchParams, Set });
    return { filters: window.overviewFilters, destination: () => destination };
}

test('reset clears values, modes, search, thresholds and paging while preserving the overview settings', () => {
    const state = loadFilters('?overviewTab=artist&artist=1&artistMode=excludes&includeFeaturedSongs=true&topSong=3&q=music&page=2&sort=songs&dir=desc&includeFeatured=true');
    state.filters.reset();
    const result = new URL(state.destination(), 'http://localhost');
    assert.equal(result.searchParams.get('overviewTab'), 'artist');
    assert.equal(result.searchParams.get('includeFeatured'), 'true');
    assert.equal(result.searchParams.get('sort'), 'songs');
    for (const name of ['artist', 'artistMode', 'includeFeaturedSongs', 'topSong', 'q', 'page']) assert.equal(result.searchParams.has(name), false);
});
