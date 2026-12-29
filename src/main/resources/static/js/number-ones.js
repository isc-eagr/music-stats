/*
 * Number Ones page: search, column sorting, merged cells and the phone list tabs.
 * Rows are rendered by the server for the picked year; search, sorts and the open list live in the URL and
 * follow the links to other years.
 */
(function () {
    const page = document.getElementById('numberOnes');
    const search = document.getElementById('n1Search');
    if (!page || !search) return;

    const params = new URLSearchParams(location.search);
    const keepLinks = Array.from(page.querySelectorAll('a[data-keep][href]')).map(el => ({ el, href: el.getAttribute('href') }));
    const paneButtons = Array.from(page.querySelectorAll('[data-pane]'));
    const cards = Array.from(page.querySelectorAll('[data-list]'));
    const tables = Array.from(page.querySelectorAll('table[data-table]')).map(readTable);

    let list = cards.some(card => card.dataset.list === params.get('list')) ? params.get('list') : cards[0].dataset.list;
    search.value = params.get('q') || '';

    search.addEventListener('input', () => update(tables));
    paneButtons.forEach(button => button.addEventListener('click', () => {
        list = button.dataset.pane;
        update([]);
    }));
    showActiveYear();
    update(tables);

    function readTable(el) {
        const table = {
            el,
            name: el.dataset.table,
            body: el.tBodies[0],
            noMatch: el.closest('[data-list]').querySelector('.n1-no-match'),
            buttons: Array.from(el.querySelectorAll('th [data-sort]')),
            rows: Array.from(el.tBodies[0].rows).map((row, index) => ({
                el: row,
                index,
                data: row.dataset,
                search: ((row.dataset.title || '') + ' ' + (row.dataset.artist || '')).toLowerCase()
            }))
        };
        table.sort = parseSort(table, params.get('sort-' + table.name)) || parseSort(table, el.dataset.default);
        table.buttons.forEach(button => button.addEventListener('click', () => {
            const key = button.dataset.sort;
            const ascFirst = 'asc' in button.dataset || 'text' in button.dataset;
            table.sort = table.sort.key === key ? { key, asc: !table.sort.asc } : { key, asc: ascFirst };
            update([table]);
        }));
        return table;
    }

    function parseSort(table, value) {
        const [key, dir] = (value || '').split('.');
        return table.buttons.some(button => button.dataset.sort === key) ? { key, asc: dir === 'asc' } : null;
    }

    function update(changed) {
        changed.forEach(render);
        cards.forEach(card => card.classList.toggle('is-open', card.dataset.list === list));
        paneButtons.forEach(button => {
            button.classList.toggle('active', button.dataset.pane === list);
            button.setAttribute('aria-pressed', String(button.dataset.pane === list));
        });
        writeUrl();
    }

    function render(table) {
        const query = search.value.trim().toLowerCase();
        const { key, asc } = table.sort;
        const text = table.buttons.some(button => button.dataset.sort === key && 'text' in button.dataset);
        const visible = table.rows.filter(row => !query || row.search.includes(query))
            .sort((a, b) => compare(a.data[key], b.data[key], text) * (asc ? 1 : -1) || a.index - b.index);
        table.body.replaceChildren(...visible.map(row => row.el));
        table.noMatch.hidden = visible.length > 0;
        if (table.name === 'periods') merge(table, visible, key === 'date');
        table.buttons.forEach(button => {
            const active = button.dataset.sort === key;
            button.classList.toggle('is-sorted', active);
            button.classList.toggle('is-asc', active && asc);
            button.closest('th').setAttribute('aria-sort', active ? (asc ? 'ascending' : 'descending') : 'none');
        });
    }

    function compare(a, b, text) {
        if (text) return a.localeCompare(b, undefined, { sensitivity: 'base' });
        if (a && a.includes('-')) return a < b ? -1 : a > b ? 1 : 0; // ISO dates
        return Number(a === undefined ? -1 : a) - Number(b === undefined ? -1 : b);
    }

    /* Listed by date, the same item or artist in consecutive periods shares one cell; any other order shows every row */
    function merge(table, rows, byDate) {
        table.el.classList.toggle('is-merged', byDate);
        mergeCells(rows, byDate, 'item', row => row.data.item, block => {
            const first = block.some(row => 'first' in row.data);
            block[0].el.querySelectorAll('.n1-no').forEach(number => number.classList.toggle('is-first', first));
        });
        mergeCells(rows, byDate, 'artist', row => row.data.artistKey);
    }

    function mergeCells(rows, byDate, name, keyOf, onBlock) {
        const blocks = [];
        rows.forEach((row, i) => {
            const above = rows[i - 1];
            const joined = byDate && above && keyOf(above) === keyOf(row)
                && Math.abs(above.data.seq - row.data.seq) === 1;
            if (joined) blocks[blocks.length - 1].push(row);
            else blocks.push([row]);
        });
        blocks.forEach(block => {
            block.forEach((row, i) => row.el.querySelectorAll('[data-merge="' + name + '"]').forEach(cell => {
                cell.hidden = i > 0;
                cell.rowSpan = i > 0 ? 1 : block.length;
            }));
            if (onBlock) onBlock(block);
        });
    }

    function writeUrl() {
        const kept = new URLSearchParams();
        if (search.value.trim()) kept.set('q', search.value.trim());
        if (list !== cards[0].dataset.list) kept.set('list', list);
        tables.forEach(table => {
            const value = table.sort.key + (table.sort.asc ? '.asc' : '.desc');
            if (value !== table.el.dataset.default) kept.set('sort-' + table.name, value);
        });
        const own = new URLSearchParams();
        ['type', 'year'].forEach(name => {
            if (params.get(name)) own.set(name, params.get(name));
        });
        history.replaceState(null, '', withParams(location.pathname + (own.size ? '?' + own : ''), kept));
        keepLinks.forEach(link => link.el.setAttribute('href', withParams(link.href, kept)));
    }

    function withParams(href, kept) {
        return kept.size ? href + (href.includes('?') ? '&' : '?') + kept : href;
    }

    /* Phones scroll the years sideways: bring the picked one into view without moving the page */
    function showActiveYear() {
        const strip = document.getElementById('n1Years');
        const active = strip.querySelector('.is-on');
        if (active) strip.scrollLeft = active.offsetLeft - (strip.clientWidth - active.offsetWidth) / 2;
    }
})();
